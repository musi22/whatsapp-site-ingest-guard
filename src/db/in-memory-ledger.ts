import { randomUUID } from "node:crypto";
import { evaluateSiteTransition, parseSiteAction } from "../domain/parser-and-leakage.js";
import {
  DeadLetterRecord,
  FencingViolationError,
  FlushBufferedResult,
  LedgerEntry,
  LedgerStore,
  MaterialBalance,
  ParsedSiteAction,
  PoisonMessageError,
  ProcessMessageResult,
  SessionRecord,
  SessionStatus,
  WhatsAppInboundEvent
} from "../types.js";

type StoredInbound = {
  event: WhatsAppInboundEvent;
  action: ParsedSiteAction;
  status: "BUFFERED_OOO" | "APPLIED" | "DEAD_LETTER";
};

export type FaultInjector = {
  afterBalanceWrite?: (tenantId: string, siteId: string, providerMessageId: string) => void;
};

/**
 * Deterministic in-memory LedgerStore implementing the exact same per-site
 * serialization, idempotency, causal reorder window, fencing epochs, and
 * rollback-safe atomic transitions as PostgresLedgerStore.
 */
export class InMemoryLedgerStore implements LedgerStore {
  private readonly inbound = new Map<string, StoredInbound>();
  private readonly balances = new Map<string, MaterialBalance>();
  private readonly ledger = new Map<string, LedgerEntry[]>();
  private readonly watermarks = new Map<string, { tsMs: number; msgId: string }>();
  private readonly sessions = new Map<string, SessionRecord>();
  private readonly dlq = new Map<string, DeadLetterRecord>();
  private readonly siteLocks = new Map<string, Promise<void>>();
  private readonly faults: FaultInjector;

  constructor(faults: FaultInjector = {}) {
    this.faults = faults;
  }

  private inboundKey(tenantId: string, providerMessageId: string): string {
    return `${tenantId}::${providerMessageId}`;
  }

  private siteKey(tenantId: string, siteId: string): string {
    return `${tenantId}::${siteId}`;
  }

  private balanceKey(tenantId: string, siteId: string, materialCode: string): string {
    return `${tenantId}::${siteId}::${materialCode}`;
  }

  private sessionKey(tenantId: string, sessionId: string): string {
    return `${tenantId}::${sessionId}`;
  }

  private async withSiteLock<T>(tenantId: string, siteId: string, fn: () => Promise<T>): Promise<T> {
    const key = this.siteKey(tenantId, siteId);
    const prev = this.siteLocks.get(key) ?? Promise.resolve();
    let release!: () => void;
    const next = new Promise<void>((resolve) => {
      release = resolve;
    });
    this.siteLocks.set(key, next);
    await prev;
    try {
      return await fn();
    } finally {
      release();
      if (this.siteLocks.get(key) === next) {
        this.siteLocks.delete(key);
      }
    }
  }

  async ingestAndApplyOrdered(
    event: WhatsAppInboundEvent,
    action: ParsedSiteAction,
    options: { reorderWindowMs?: number; holdOutOfOrder?: boolean } = {}
  ): Promise<ProcessMessageResult> {
    return this.withSiteLock(event.tenantId, event.siteId, async () => {
      const msgKey = this.inboundKey(event.tenantId, event.providerMessageId);
      if (this.inbound.has(msgKey)) {
        return { outcome: "DUPLICATE_IGNORED", providerMessageId: event.providerMessageId };
      }

      const maxClockSkewMs = 60_000;
      if (event.messageTimestampMs > event.receivedAtMs + maxClockSkewMs) {
        throw new PoisonMessageError(
          `Future messageTimestampMs exceeds clock skew tolerance (${event.providerMessageId})`
        );
      }

      if (event.fencingEpoch !== undefined && event.sessionId === undefined) {
        throw new FencingViolationError("fencingEpoch provided without sessionId");
      }
      if (event.sessionId !== undefined) {
        const session = this.sessions.get(this.sessionKey(event.tenantId, event.sessionId));
        if (session && event.fencingEpoch !== session.fencingEpoch) {
          throw new FencingViolationError(
            `Fencing mismatch for ${event.sessionId}: event epoch=${String(event.fencingEpoch)} !== active=${session.fencingEpoch}`
          );
        }
      }

      const reorderWindowMs = options.reorderWindowMs ?? 0;
      const holdOutOfOrder = options.holdOutOfOrder ?? reorderWindowMs > 0;
      const watermark = this.watermarks.get(this.siteKey(event.tenantId, event.siteId));
      const ageMs = event.receivedAtMs - event.messageTimestampMs;
      const needsWaitForWindow =
        holdOutOfOrder &&
        reorderWindowMs > 0 &&
        ageMs < reorderWindowMs &&
        (!watermark || event.messageTimestampMs >= watermark.tsMs);

      if (needsWaitForWindow) {
        this.inbound.set(msgKey, { event, action, status: "BUFFERED_OOO" });
        return {
          outcome: "BUFFERED_OUT_OF_ORDER",
          providerMessageId: event.providerMessageId,
          reason: `Held for ${reorderWindowMs}ms causal reorder window (age=${ageMs}ms)`
        };
      }

      const entry = this.applyTransactional(event, action, msgKey);
      return { outcome: "APPLIED", entries: [entry] };
    });
  }

  async flushReadyBuffered(
    tenantId: string,
    siteId: string,
    nowMs: number,
    reorderWindowMs: number
  ): Promise<FlushBufferedResult> {
    return this.withSiteLock(tenantId, siteId, async () => {
      const ready: Array<{ key: string; rec: StoredInbound }> = [];
      let earliestPendingTs: number | null = null;

      for (const [key, rec] of this.inbound.entries()) {
        if (
          rec.status === "BUFFERED_OOO" &&
          rec.event.tenantId === tenantId &&
          rec.event.siteId === siteId
        ) {
          if (nowMs - rec.event.messageTimestampMs >= reorderWindowMs) {
            ready.push({ key, rec });
          } else if (
            earliestPendingTs === null ||
            rec.event.messageTimestampMs < earliestPendingTs
          ) {
            earliestPendingTs = rec.event.messageTimestampMs;
          }
        }
      }

      ready.sort((a, b) => {
        if (a.rec.event.messageTimestampMs !== b.rec.event.messageTimestampMs) {
          return a.rec.event.messageTimestampMs - b.rec.event.messageTimestampMs;
        }
        return a.rec.event.providerMessageId.localeCompare(b.rec.event.providerMessageId);
      });

      const entries: LedgerEntry[] = [];
      const deadLetters: DeadLetterRecord[] = [];
      for (const item of ready) {
        try {
          const parsedAction = item.rec.action ?? parseSiteAction(item.rec.event);
          const entry = this.applyTransactional(item.rec.event, parsedAction, item.key);
          entries.push(entry);
        } catch (err) {
          if (err instanceof PoisonMessageError) {
            item.rec.status = "DEAD_LETTER";
            const dlq = await this.recordDeadLetter({
              tenantId,
              siteId,
              providerMessageId: item.rec.event.providerMessageId,
              classification: err.classification,
              attempts: 1,
              errorMessage: err.message,
              payload: item.rec.event
            });
            deadLetters.push(dlq);
            continue;
          }
          throw err;
        }
      }

      return {
        entries,
        deadLetters,
        nextFlushAtMs: earliestPendingTs !== null ? earliestPendingTs + reorderWindowMs : null
      };
    });
  }

  private applyTransactional(
    event: WhatsAppInboundEvent,
    action: ParsedSiteAction,
    msgKey: string
  ): LedgerEntry {
    const bKey = this.balanceKey(event.tenantId, event.siteId, action.materialCode);
    const sKey = this.siteKey(event.tenantId, event.siteId);

    const prevBalance = this.balances.get(bKey);
    const prevInbound = this.inbound.get(msgKey);
    const prevWatermark = this.watermarks.get(sKey);
    const prevLedgerLen = (this.ledger.get(sKey) ?? []).length;

    try {
      const transition = evaluateSiteTransition(prevBalance, event.tenantId, event.siteId, action);
      this.balances.set(bKey, transition.nextBalance);

      if (this.faults.afterBalanceWrite) {
        this.faults.afterBalanceWrite(event.tenantId, event.siteId, event.providerMessageId);
      }

      const entry: LedgerEntry = {
        entryId: randomUUID(),
        tenantId: event.tenantId,
        siteId: event.siteId,
        materialCode: action.materialCode,
        providerMessageId: event.providerMessageId,
        eventType: action.eventType,
        deltaQty: transition.deltaQty,
        balanceAfter: transition.nextBalance.onHandQty,
        invoicedAmountMinor: action.invoicedAmountMinor,
        expectedAmountMinor: transition.expectedAmountMinor,
        leakageMinor: transition.leakageMinor,
        leakageReason: transition.leakageReason,
        createdAtIso: new Date().toISOString()
      };

      const entries = this.ledger.get(sKey) ?? [];
      entries.push(entry);
      this.ledger.set(sKey, entries);

      this.inbound.set(msgKey, { event, action, status: "APPLIED" });
      if (!prevWatermark || event.messageTimestampMs >= prevWatermark.tsMs) {
        this.watermarks.set(sKey, {
          tsMs: event.messageTimestampMs,
          msgId: event.providerMessageId
        });
      }
      return entry;
    } catch (err) {
      // Simulate full SQL ROLLBACK on partial transaction failure
      if (prevBalance) {
        this.balances.set(bKey, prevBalance);
      } else {
        this.balances.delete(bKey);
      }
      if (prevInbound) {
        this.inbound.set(msgKey, prevInbound);
      } else {
        this.inbound.delete(msgKey);
      }
      if (prevWatermark) {
        this.watermarks.set(sKey, prevWatermark);
      } else {
        this.watermarks.delete(sKey);
      }
      const list = this.ledger.get(sKey);
      if (list) {
        list.length = prevLedgerLen;
      }
      throw err;
    }
  }

  async getSiteSummary(
    tenantId: string,
    siteId: string
  ): Promise<{ balances: MaterialBalance[]; ledger: LedgerEntry[]; bufferedCount: number }> {
    const balances: MaterialBalance[] = [];
    const prefix = `${tenantId}::${siteId}::`;
    for (const [k, v] of this.balances.entries()) {
      if (k.startsWith(prefix)) {
        balances.push({ ...v });
      }
    }
    const ledger = [...(this.ledger.get(this.siteKey(tenantId, siteId)) ?? [])];
    let bufferedCount = 0;
    for (const rec of this.inbound.values()) {
      if (
        rec.status === "BUFFERED_OOO" &&
        rec.event.tenantId === tenantId &&
        rec.event.siteId === siteId
      ) {
        bufferedCount += 1;
      }
    }
    return { balances, ledger, bufferedCount };
  }

  async recordDeadLetter(
    record: Omit<DeadLetterRecord, "dlqId" | "replayedAtIso" | "createdAtIso">
  ): Promise<DeadLetterRecord> {
    const msgKey = this.inboundKey(record.tenantId, record.providerMessageId);
    const existing = this.dlq.get(msgKey);
    if (existing) {
      return { ...existing };
    }
    const created: DeadLetterRecord = {
      ...record,
      dlqId: randomUUID(),
      replayedAtIso: null,
      createdAtIso: new Date().toISOString()
    };
    this.dlq.set(msgKey, created);
    return { ...created };
  }

  async listDeadLetters(tenantId?: string): Promise<DeadLetterRecord[]> {
    const out: DeadLetterRecord[] = [];
    for (const rec of this.dlq.values()) {
      if (!tenantId || rec.tenantId === tenantId) {
        out.push({ ...rec });
      }
    }
    return out;
  }

  async markDeadLetterReplayed(dlqId: string): Promise<DeadLetterRecord | null> {
    for (const [k, rec] of this.dlq.entries()) {
      if (rec.dlqId === dlqId) {
        const updated: DeadLetterRecord = { ...rec, replayedAtIso: new Date().toISOString() };
        this.dlq.set(k, updated);
        return { ...updated };
      }
    }
    return null;
  }

  async acquireOrRenewSessionLease(
    tenantId: string,
    sessionId: string,
    owner: string,
    ttlMs: number,
    nowMs: number = Date.now()
  ): Promise<SessionRecord> {
    const sKey = this.sessionKey(tenantId, sessionId);
    const existing = this.sessions.get(sKey);

    if (!existing) {
      const created: SessionRecord = {
        tenantId,
        sessionId,
        status: "CONNECTING",
        credsJson: {},
        keysJson: {},
        fencingEpoch: 1,
        leaseOwner: owner,
        leaseExpiresAtMs: nowMs + ttlMs
      };
      this.sessions.set(sKey, created);
      return { ...created };
    }

    const leaseExpired =
      existing.leaseExpiresAtMs === null || existing.leaseExpiresAtMs <= nowMs;
    if (existing.leaseOwner !== owner && !leaseExpired) {
      throw new FencingViolationError(
        `Session ${sessionId} is actively leased by ${existing.leaseOwner} until ${existing.leaseExpiresAtMs}`
      );
    }

    const nextEpoch =
      existing.leaseOwner === owner ? existing.fencingEpoch : existing.fencingEpoch + 1;
    const updated: SessionRecord = {
      ...existing,
      fencingEpoch: nextEpoch,
      leaseOwner: owner,
      leaseExpiresAtMs: nowMs + ttlMs
    };
    this.sessions.set(sKey, updated);
    return { ...updated };
  }

  async updateSessionAuthState(
    tenantId: string,
    sessionId: string,
    expectedEpoch: number,
    update: {
      status?: SessionStatus;
      credsJson?: Record<string, unknown>;
      keysJson?: Record<string, unknown>;
    }
  ): Promise<SessionRecord> {
    const sKey = this.sessionKey(tenantId, sessionId);
    const existing = this.sessions.get(sKey);
    if (!existing) {
      throw new FencingViolationError(`Session ${sessionId} not initialized`);
    }
    if (existing.fencingEpoch !== expectedEpoch) {
      throw new FencingViolationError(
        `CAS fencing conflict on ${sessionId}: expected epoch=${expectedEpoch}, current=${existing.fencingEpoch}`
      );
    }

    const updated: SessionRecord = {
      ...existing,
      status: update.status ?? existing.status,
      credsJson: update.credsJson ?? existing.credsJson,
      keysJson: update.keysJson ?? existing.keysJson
    };
    this.sessions.set(sKey, updated);
    return { ...updated };
  }

  async getSession(tenantId: string, sessionId: string): Promise<SessionRecord | null> {
    const rec = this.sessions.get(this.sessionKey(tenantId, sessionId));
    return rec ? { ...rec } : null;
  }
}
