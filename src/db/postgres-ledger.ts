import { randomUUID } from "node:crypto";
import type { Pool, PoolClient, QueryResult } from "pg";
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

export type SqlClientLike = Pick<PoolClient, "query" | "release">;
export type SqlPoolLike = Pick<Pool, "connect" | "query">;

/**
 * Production PostgreSQL LedgerStore using explicit transactions, per-site
 * advisory + row locks (`SELECT ... FOR UPDATE`), CAS fencing epochs,
 * and idempotent `ON CONFLICT DO NOTHING` deduplication.
 */
export class PostgresLedgerStore implements LedgerStore {
  constructor(private readonly pool: SqlPoolLike) {}

  private async withTransaction<T>(fn: (client: SqlClientLike) => Promise<T>): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      const result = await fn(client);
      await client.query("COMMIT");
      return result;
    } catch (err) {
      await client.query("ROLLBACK").catch(() => undefined);
      throw err;
    } finally {
      client.release();
    }
  }

  private async lockSite(client: SqlClientLike, tenantId: string, siteId: string): Promise<void> {
    // Transaction-scoped advisory lock linearizes site operations even before the first material row exists.
    await client.query("SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))", [
      tenantId,
      siteId
    ]);
  }

  async ingestAndApplyOrdered(
    event: WhatsAppInboundEvent,
    action: ParsedSiteAction,
    options: { reorderWindowMs?: number; holdOutOfOrder?: boolean } = {}
  ): Promise<ProcessMessageResult> {
    return this.withTransaction(async (client) => {
      await this.lockSite(client, event.tenantId, event.siteId);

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
        const sessRes = await client.query<{ fencing_epoch: string | number }>(
          `SELECT fencing_epoch FROM wa_sessions WHERE tenant_id = $1 AND session_id = $2`,
          [event.tenantId, event.sessionId]
        );
        const row = sessRes.rows[0];
        if (row && event.fencingEpoch !== Number(row.fencing_epoch)) {
          throw new FencingViolationError(
            `Fencing mismatch for ${event.sessionId}: event epoch=${String(event.fencingEpoch)} !== active=${row.fencing_epoch}`
          );
        }
      }

      const reorderWindowMs = options.reorderWindowMs ?? 0;
      const holdOutOfOrder = options.holdOutOfOrder ?? reorderWindowMs > 0;

      const wmRes = await client.query<{ last_applied_ts_ms: string | number }>(
        `SELECT last_applied_ts_ms FROM site_ordering_watermarks WHERE tenant_id = $1 AND site_id = $2 FOR UPDATE`,
        [event.tenantId, event.siteId]
      );
      const watermarkTs = wmRes.rows[0] ? Number(wmRes.rows[0].last_applied_ts_ms) : 0;
      const ageMs = event.receivedAtMs - event.messageTimestampMs;
      const needsWaitForWindow =
        holdOutOfOrder &&
        reorderWindowMs > 0 &&
        ageMs < reorderWindowMs &&
        event.messageTimestampMs >= watermarkTs;

      const initialStatus = needsWaitForWindow ? "BUFFERED_OOO" : "RECEIVED";
      const insertInbound = await client.query<{ provider_message_id: string }>(
        `INSERT INTO inbound_messages (
           tenant_id, provider_message_id, site_id, chat_jid, sender_phone,
           source, kind, raw_text, message_ts_ms, received_at_ms, payload_json, status
         ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb,$12)
         ON CONFLICT (tenant_id, provider_message_id) DO NOTHING
         RETURNING provider_message_id`,
        [
          event.tenantId,
          event.providerMessageId,
          event.siteId,
          event.chatJid,
          event.senderPhone,
          event.source,
          event.kind,
          event.rawText,
          event.messageTimestampMs,
          event.receivedAtMs,
          JSON.stringify(event),
          initialStatus
        ]
      );

      if (insertInbound.rowCount === 0) {
        return { outcome: "DUPLICATE_IGNORED", providerMessageId: event.providerMessageId };
      }

      if (needsWaitForWindow) {
        return {
          outcome: "BUFFERED_OUT_OF_ORDER",
          providerMessageId: event.providerMessageId,
          reason: `Held for ${reorderWindowMs}ms causal reorder window (age=${ageMs}ms)`
        };
      }

      const entry = await this.applyActionInsideTx(client, event, action);
      return { outcome: "APPLIED", entries: [entry] };
    });
  }

  async flushReadyBuffered(
    tenantId: string,
    siteId: string,
    nowMs: number,
    reorderWindowMs: number
  ): Promise<FlushBufferedResult> {
    return this.withTransaction(async (client) => {
      await this.lockSite(client, tenantId, siteId);
      const readyRes = await client.query<{ payload_json: WhatsAppInboundEvent | string }>(
        `SELECT payload_json FROM inbound_messages
         WHERE tenant_id = $1 AND site_id = $2 AND status = 'BUFFERED_OOO'
           AND ($3::bigint - message_ts_ms) >= $4::bigint
         ORDER BY message_ts_ms ASC, provider_message_id ASC
         FOR UPDATE`,
        [tenantId, siteId, nowMs, reorderWindowMs]
      );

      const entries: LedgerEntry[] = [];
      const deadLetters: DeadLetterRecord[] = [];
      for (const row of readyRes.rows) {
        const event =
          typeof row.payload_json === "string"
            ? (JSON.parse(row.payload_json) as WhatsAppInboundEvent)
            : row.payload_json;
        await client.query("SAVEPOINT flush_item");
        try {
          const action = parseSiteAction(event);
          const entry = await this.applyActionInsideTx(client, event, action);
          await client.query("RELEASE SAVEPOINT flush_item");
          entries.push(entry);
        } catch (err) {
          if (err instanceof PoisonMessageError) {
            await client.query("ROLLBACK TO SAVEPOINT flush_item");
            await client.query("RELEASE SAVEPOINT flush_item");
            await client.query(
              `UPDATE inbound_messages SET status = 'DEAD_LETTER'
               WHERE tenant_id = $1 AND provider_message_id = $2`,
              [event.tenantId, event.providerMessageId]
            );
            const dlqId = randomUUID();
            const dlqRes = await client.query<{ created_at: Date }>(
              `INSERT INTO dead_letter_events (
                 dlq_id, tenant_id, site_id, provider_message_id, classification, attempts, error_message, payload_json
               ) VALUES ($1,$2,$3,$4,$5,1,$6,$7::jsonb)
               ON CONFLICT (tenant_id, provider_message_id) DO UPDATE SET error_message = EXCLUDED.error_message
               RETURNING created_at`,
              [
                dlqId,
                event.tenantId,
                event.siteId,
                event.providerMessageId,
                err.classification,
                err.message,
                JSON.stringify(event)
              ]
            );
            deadLetters.push({
              dlqId,
              tenantId: event.tenantId,
              siteId: event.siteId,
              providerMessageId: event.providerMessageId,
              classification: err.classification,
              attempts: 1,
              errorMessage: err.message,
              payload: event,
              replayedAtIso: null,
              createdAtIso: (dlqRes.rows[0]?.created_at ?? new Date()).toISOString()
            });
            continue;
          }
          throw err;
        }
      }

      const remRes = await client.query<{ min_ts: string | number | null }>(
        `SELECT MIN(message_ts_ms) AS min_ts FROM inbound_messages
         WHERE tenant_id = $1 AND site_id = $2 AND status = 'BUFFERED_OOO'`,
        [tenantId, siteId]
      );
      const minTs = remRes.rows[0]?.min_ts;
      return {
        entries,
        deadLetters,
        nextFlushAtMs: minTs !== null && minTs !== undefined ? Number(minTs) + reorderWindowMs : null
      };
    });
  }

  private async applyActionInsideTx(
    client: SqlClientLike,
    event: WhatsAppInboundEvent,
    action: ParsedSiteAction
  ): Promise<LedgerEntry> {
    const balRes = await client.query<{
      unit: string;
      on_hand_qty: number;
      verified_received_qty: number;
      claimed_billed_qty: number;
    }>(
      `SELECT unit, on_hand_qty, verified_received_qty, claimed_billed_qty
       FROM site_material_balances
       WHERE tenant_id = $1 AND site_id = $2 AND material_code = $3
       FOR UPDATE`,
      [event.tenantId, event.siteId, action.materialCode]
    );

    const existingRow = balRes.rows[0];
    const current: MaterialBalance | undefined = existingRow
      ? {
          tenantId: event.tenantId,
          siteId: event.siteId,
          materialCode: action.materialCode,
          unit: existingRow.unit,
          onHandQty: Number(existingRow.on_hand_qty),
          verifiedReceivedQty: Number(existingRow.verified_received_qty),
          claimedBilledQty: Number(existingRow.claimed_billed_qty)
        }
      : undefined;

    const transition = evaluateSiteTransition(current, event.tenantId, event.siteId, action);
    const nb = transition.nextBalance;

    await client.query(
      `INSERT INTO site_material_balances (
         tenant_id, site_id, material_code, unit, on_hand_qty, verified_received_qty, claimed_billed_qty, updated_at
       ) VALUES ($1,$2,$3,$4,$5,$6,$7,NOW())
       ON CONFLICT (tenant_id, site_id, material_code) DO UPDATE SET
         on_hand_qty = EXCLUDED.on_hand_qty,
         verified_received_qty = EXCLUDED.verified_received_qty,
         claimed_billed_qty = EXCLUDED.claimed_billed_qty,
         updated_at = NOW()`,
      [
        nb.tenantId,
        nb.siteId,
        nb.materialCode,
        nb.unit,
        nb.onHandQty,
        nb.verifiedReceivedQty,
        nb.claimedBilledQty
      ]
    );

    const entryId = randomUUID();
    await client.query(
      `INSERT INTO site_inventory_ledger (
         entry_id, tenant_id, site_id, material_code, provider_message_id,
         event_type, delta_qty, balance_after, invoiced_amount_minor, expected_amount_minor,
         leakage_minor, leakage_reason
       ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
      [
        entryId,
        event.tenantId,
        event.siteId,
        action.materialCode,
        event.providerMessageId,
        action.eventType,
        transition.deltaQty,
        nb.onHandQty,
        action.invoicedAmountMinor,
        transition.expectedAmountMinor,
        transition.leakageMinor,
        transition.leakageReason
      ]
    );

    await client.query(
      `UPDATE inbound_messages SET status = 'APPLIED', applied_at = NOW()
       WHERE tenant_id = $1 AND provider_message_id = $2`,
      [event.tenantId, event.providerMessageId]
    );

    await client.query(
      `INSERT INTO site_ordering_watermarks (tenant_id, site_id, last_applied_ts_ms, last_applied_msg_id, updated_at)
       VALUES ($1,$2,$3,$4,NOW())
       ON CONFLICT (tenant_id, site_id) DO UPDATE SET
         last_applied_ts_ms = GREATEST(site_ordering_watermarks.last_applied_ts_ms, EXCLUDED.last_applied_ts_ms),
         last_applied_msg_id = CASE
           WHEN EXCLUDED.last_applied_ts_ms >= site_ordering_watermarks.last_applied_ts_ms
             THEN EXCLUDED.last_applied_msg_id
           ELSE site_ordering_watermarks.last_applied_msg_id
         END,
         updated_at = NOW()`,
      [event.tenantId, event.siteId, event.messageTimestampMs, event.providerMessageId]
    );

    return {
      entryId,
      tenantId: event.tenantId,
      siteId: event.siteId,
      materialCode: action.materialCode,
      providerMessageId: event.providerMessageId,
      eventType: action.eventType,
      deltaQty: transition.deltaQty,
      balanceAfter: nb.onHandQty,
      invoicedAmountMinor: action.invoicedAmountMinor,
      expectedAmountMinor: transition.expectedAmountMinor,
      leakageMinor: transition.leakageMinor,
      leakageReason: transition.leakageReason,
      createdAtIso: new Date().toISOString()
    };
  }

  async getSiteSummary(
    tenantId: string,
    siteId: string
  ): Promise<{ balances: MaterialBalance[]; ledger: LedgerEntry[]; bufferedCount: number }> {
    const balRes = await this.pool.query<{
      tenant_id: string;
      site_id: string;
      material_code: string;
      unit: string;
      on_hand_qty: number;
      verified_received_qty: number;
      claimed_billed_qty: number;
    }>(
      `SELECT tenant_id, site_id, material_code, unit, on_hand_qty, verified_received_qty, claimed_billed_qty
       FROM site_material_balances WHERE tenant_id = $1 AND site_id = $2`,
      [tenantId, siteId]
    );
    const ledgerRes = await this.pool.query<{
      entry_id: string;
      tenant_id: string;
      site_id: string;
      material_code: string;
      provider_message_id: string;
      event_type: ParsedSiteAction["eventType"];
      delta_qty: number;
      balance_after: number;
      invoiced_amount_minor: string | number;
      expected_amount_minor: string | number;
      leakage_minor: string | number;
      leakage_reason: string | null;
      created_at: Date | string;
    }>(
      `SELECT entry_id, tenant_id, site_id, material_code, provider_message_id,
              event_type, delta_qty, balance_after, invoiced_amount_minor, expected_amount_minor,
              leakage_minor, leakage_reason, created_at
       FROM site_inventory_ledger WHERE tenant_id = $1 AND site_id = $2
       ORDER BY created_at ASC`,
      [tenantId, siteId]
    );
    const bufRes = await this.pool.query<{ cnt: string }>(
      `SELECT COUNT(*)::text AS cnt FROM inbound_messages
       WHERE tenant_id = $1 AND site_id = $2 AND status = 'BUFFERED_OOO'`,
      [tenantId, siteId]
    );

    return {
      balances: balRes.rows.map((r) => ({
        tenantId: r.tenant_id,
        siteId: r.site_id,
        materialCode: r.material_code,
        unit: r.unit,
        onHandQty: Number(r.on_hand_qty),
        verifiedReceivedQty: Number(r.verified_received_qty),
        claimedBilledQty: Number(r.claimed_billed_qty)
      })),
      ledger: ledgerRes.rows.map((r) => ({
        entryId: r.entry_id,
        tenantId: r.tenant_id,
        siteId: r.site_id,
        materialCode: r.material_code,
        providerMessageId: r.provider_message_id,
        eventType: r.event_type,
        deltaQty: Number(r.delta_qty),
        balanceAfter: Number(r.balance_after),
        invoicedAmountMinor: Number(r.invoiced_amount_minor),
        expectedAmountMinor: Number(r.expected_amount_minor),
        leakageMinor: Number(r.leakage_minor),
        leakageReason: r.leakage_reason,
        createdAtIso: new Date(r.created_at).toISOString()
      })),
      bufferedCount: Number(bufRes.rows[0]?.cnt ?? 0)
    };
  }

  async recordDeadLetter(
    record: Omit<DeadLetterRecord, "dlqId" | "replayedAtIso" | "createdAtIso">
  ): Promise<DeadLetterRecord> {
    const dlqId = randomUUID();
    const res = await this.pool.query<{
      dlq_id: string;
      replayed_at: Date | null;
      created_at: Date;
    }>(
      `INSERT INTO dead_letter_events (
         dlq_id, tenant_id, site_id, provider_message_id, classification, attempts, error_message, payload_json
       ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8::jsonb)
       ON CONFLICT (tenant_id, provider_message_id) DO UPDATE SET
         attempts = EXCLUDED.attempts,
         error_message = EXCLUDED.error_message
       RETURNING dlq_id, replayed_at, created_at`,
      [
        dlqId,
        record.tenantId,
        record.siteId,
        record.providerMessageId,
        record.classification,
        record.attempts,
        record.errorMessage,
        JSON.stringify(record.payload)
      ]
    );
    const row = res.rows[0]!;
    return {
      ...record,
      dlqId: row.dlq_id,
      replayedAtIso: row.replayed_at ? row.replayed_at.toISOString() : null,
      createdAtIso: row.created_at.toISOString()
    };
  }

  async listDeadLetters(tenantId?: string): Promise<DeadLetterRecord[]> {
    const res: QueryResult<{
      dlq_id: string;
      tenant_id: string;
      site_id: string;
      provider_message_id: string;
      classification: DeadLetterRecord["classification"];
      attempts: number;
      error_message: string;
      payload_json: unknown;
      replayed_at: Date | null;
      created_at: Date;
    }> = tenantId
      ? await this.pool.query(`SELECT * FROM dead_letter_events WHERE tenant_id = $1 ORDER BY created_at DESC`, [tenantId])
      : await this.pool.query(`SELECT * FROM dead_letter_events ORDER BY created_at DESC`);
    return res.rows.map((r) => ({
      dlqId: r.dlq_id,
      tenantId: r.tenant_id,
      siteId: r.site_id,
      providerMessageId: r.provider_message_id,
      classification: r.classification,
      attempts: r.attempts,
      errorMessage: r.error_message,
      payload: r.payload_json,
      replayedAtIso: r.replayed_at ? r.replayed_at.toISOString() : null,
      createdAtIso: r.created_at.toISOString()
    }));
  }

  async markDeadLetterReplayed(dlqId: string): Promise<DeadLetterRecord | null> {
    const res = await this.pool.query<{
      dlq_id: string;
      tenant_id: string;
      site_id: string;
      provider_message_id: string;
      classification: DeadLetterRecord["classification"];
      attempts: number;
      error_message: string;
      payload_json: unknown;
      replayed_at: Date;
      created_at: Date;
    }>(`UPDATE dead_letter_events SET replayed_at = NOW() WHERE dlq_id = $1 RETURNING *`, [dlqId]);
    const r = res.rows[0];
    if (!r) return null;
    return {
      dlqId: r.dlq_id,
      tenantId: r.tenant_id,
      siteId: r.site_id,
      providerMessageId: r.provider_message_id,
      classification: r.classification,
      attempts: r.attempts,
      errorMessage: r.error_message,
      payload: r.payload_json,
      replayedAtIso: r.replayed_at.toISOString(),
      createdAtIso: r.created_at.toISOString()
    };
  }

  async acquireOrRenewSessionLease(
    tenantId: string,
    sessionId: string,
    owner: string,
    ttlMs: number,
    nowMs: number = Date.now()
  ): Promise<SessionRecord> {
    return this.withTransaction(async (client) => {
      const expiresAt = new Date(nowMs + ttlMs);
      const res = await client.query<{
        status: SessionStatus;
        creds_json: Record<string, unknown>;
        keys_json: Record<string, unknown>;
        fencing_epoch: string | number;
        lease_owner: string | null;
        lease_expires_at: Date | null;
      }>(
        `SELECT status, creds_json, keys_json, fencing_epoch, lease_owner, lease_expires_at
         FROM wa_sessions WHERE tenant_id = $1 AND session_id = $2 FOR UPDATE`,
        [tenantId, sessionId]
      );

      const existing = res.rows[0];
      if (!existing) {
        await client.query(
          `INSERT INTO wa_sessions (tenant_id, session_id, status, fencing_epoch, lease_owner, lease_expires_at)
           VALUES ($1,$2,'CONNECTING',1,$3,$4)`,
          [tenantId, sessionId, owner, expiresAt]
        );
        return {
          tenantId,
          sessionId,
          status: "CONNECTING",
          credsJson: {},
          keysJson: {},
          fencingEpoch: 1,
          leaseOwner: owner,
          leaseExpiresAtMs: expiresAt.getTime()
        };
      }

      const existingExp = existing.lease_expires_at ? existing.lease_expires_at.getTime() : null;
      if (existing.lease_owner !== owner && existingExp !== null && existingExp > nowMs) {
        throw new FencingViolationError(
          `Session ${sessionId} is actively leased by ${existing.lease_owner} until ${existingExp}`
        );
      }

      const nextEpoch =
        existing.lease_owner === owner
          ? Number(existing.fencing_epoch)
          : Number(existing.fencing_epoch) + 1;

      await client.query(
        `UPDATE wa_sessions
         SET fencing_epoch = $3, lease_owner = $4, lease_expires_at = $5, updated_at = NOW()
         WHERE tenant_id = $1 AND session_id = $2`,
        [tenantId, sessionId, nextEpoch, owner, expiresAt]
      );

      return {
        tenantId,
        sessionId,
        status: existing.status,
        credsJson: existing.creds_json,
        keysJson: existing.keys_json,
        fencingEpoch: nextEpoch,
        leaseOwner: owner,
        leaseExpiresAtMs: expiresAt.getTime()
      };
    });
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
    const res = await this.pool.query<{
      status: SessionStatus;
      creds_json: Record<string, unknown>;
      keys_json: Record<string, unknown>;
      fencing_epoch: string | number;
      lease_owner: string | null;
      lease_expires_at: Date | null;
    }>(
      `UPDATE wa_sessions SET
         status = COALESCE($4, status),
         creds_json = COALESCE($5::jsonb, creds_json),
         keys_json = COALESCE($6::jsonb, keys_json),
         updated_at = NOW()
       WHERE tenant_id = $1 AND session_id = $2 AND fencing_epoch = $3
       RETURNING status, creds_json, keys_json, fencing_epoch, lease_owner, lease_expires_at`,
      [
        tenantId,
        sessionId,
        expectedEpoch,
        update.status ?? null,
        update.credsJson ? JSON.stringify(update.credsJson) : null,
        update.keysJson ? JSON.stringify(update.keysJson) : null
      ]
    );
    const row = res.rows[0];
    if (!row) {
      throw new FencingViolationError(
        `CAS fencing conflict or missing session ${sessionId} at epoch=${expectedEpoch}`
      );
    }
    return {
      tenantId,
      sessionId,
      status: row.status,
      credsJson: row.creds_json,
      keysJson: row.keys_json,
      fencingEpoch: Number(row.fencing_epoch),
      leaseOwner: row.lease_owner,
      leaseExpiresAtMs: row.lease_expires_at ? row.lease_expires_at.getTime() : null
    };
  }

  async getSession(tenantId: string, sessionId: string): Promise<SessionRecord | null> {
    const res = await this.pool.query<{
      status: SessionStatus;
      creds_json: Record<string, unknown>;
      keys_json: Record<string, unknown>;
      fencing_epoch: string | number;
      lease_owner: string | null;
      lease_expires_at: Date | null;
    }>(`SELECT * FROM wa_sessions WHERE tenant_id = $1 AND session_id = $2`, [
      tenantId,
      sessionId
    ]);
    const r = res.rows[0];
    if (!r) return null;
    return {
      tenantId,
      sessionId,
      status: r.status,
      credsJson: r.creds_json,
      keysJson: r.keys_json,
      fencingEpoch: Number(r.fencing_epoch),
      leaseOwner: r.lease_owner,
      leaseExpiresAtMs: r.lease_expires_at ? r.lease_expires_at.getTime() : null
    };
  }
}
