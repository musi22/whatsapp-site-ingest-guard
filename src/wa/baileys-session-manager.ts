import {
  FencingViolationError,
  LedgerStore,
  SessionRecord,
  WhatsAppInboundEvent
} from "../types.js";

export type CloudWebhookBody = {
  entry?: Array<{
    changes?: Array<{
      value?: {
        metadata?: { phone_number_id?: string };
        messages?: Array<{
          id: string;
          from: string;
          timestamp: string;
          type: "text" | "audio" | "image";
          text?: { body?: string };
          audio?: { id?: string; caption?: string };
          image?: { id?: string; caption?: string };
        }>;
      };
    }>;
  }>;
};

/**
 * Normalizes a WhatsApp Cloud API webhook payload into canonical domain events,
 * mapping phone_number_id / sender group into tenant + site identifiers.
 */
export function normalizeCloudWebhook(
  body: CloudWebhookBody,
  routing: { tenantId: string; siteIdByPhone?: Record<string, string>; defaultSiteId: string },
  receivedAtMs: number = Date.now()
): WhatsAppInboundEvent[] {
  const events: WhatsAppInboundEvent[] = [];
  for (const entry of body.entry ?? []) {
    for (const change of entry.changes ?? []) {
      const value = change.value;
      const phoneNumberId = value?.metadata?.phone_number_id ?? "cloud-default";
      for (const msg of value?.messages ?? []) {
        const map = routing.siteIdByPhone;
        const siteId =
          map && Object.prototype.hasOwnProperty.call(map, msg.from)
            ? map[msg.from]!
            : routing.defaultSiteId;
        const kind =
          msg.type === "audio" ? "voice_note" : msg.type === "image" ? "image_receipt" : "text";
        const rawText =
          msg.text?.body ?? msg.image?.caption ?? msg.audio?.caption ?? `[${msg.type}]`;
        const tsSec = Number(msg.timestamp);
        const messageTimestampMs = Number.isFinite(tsSec) && tsSec > 0 ? tsSec * 1000 : receivedAtMs;

        events.push({
          tenantId: routing.tenantId,
          siteId,
          chatJid: `${msg.from}@s.whatsapp.net`,
          senderPhone: msg.from,
          providerMessageId: msg.id,
          messageTimestampMs,
          receivedAtMs,
          source: "cloud_api",
          kind,
          rawText,
          sessionId: phoneNumberId
        });
      }
    }
  }
  return events;
}

export type BaileysConnectionUpdate =
  | { state: "qr"; qrCode: string }
  | { state: "open"; creds: Record<string, unknown> }
  | { state: "close"; statusCode: number; reason?: string };

export type ReconnectDecision =
  | { action: "REQUIRE_NEW_QR" }
  | { action: "RECONNECT"; delayMs: number }
  | { action: "STEP_DOWN_FENCED"; reason: string };

const LOGGED_OUT_CODE = 401;

/**
 * Coordinates a Baileys WhatsApp Web session with Postgres-backed credential/key persistence,
 * monotonic fencing epochs (preventing split-brain multi-pod consumption), and jittered reconnects.
 */
export class BaileysSessionSupervisor {
  private epoch: number | null = null;
  private reconnectAttempt = 0;

  constructor(
    private readonly store: LedgerStore,
    private readonly tenantId: string,
    private readonly sessionId: string,
    private readonly workerId: string,
    private readonly leaseTtlMs: number = 30_000
  ) {}

  get currentEpoch(): number | null {
    return this.epoch;
  }

  async acquireLease(nowMs: number = Date.now()): Promise<SessionRecord> {
    const rec = await this.store.acquireOrRenewSessionLease(
      this.tenantId,
      this.sessionId,
      this.workerId,
      this.leaseTtlMs,
      nowMs
    );
    this.epoch = rec.fencingEpoch;
    return rec;
  }

  async handleConnectionUpdate(update: BaileysConnectionUpdate): Promise<ReconnectDecision | SessionRecord> {
    if (this.epoch === null) {
      throw new FencingViolationError(`Session ${this.sessionId} has no active lease`);
    }

    try {
      if (update.state === "qr") {
        return await this.store.updateSessionAuthState(this.tenantId, this.sessionId, this.epoch, {
          status: "QR_REQUIRED"
        });
      }
      if (update.state === "open") {
        this.reconnectAttempt = 0;
        return await this.store.updateSessionAuthState(this.tenantId, this.sessionId, this.epoch, {
          status: "CONNECTED",
          credsJson: update.creds
        });
      }

      if (update.statusCode === LOGGED_OUT_CODE) {
        await this.store.updateSessionAuthState(this.tenantId, this.sessionId, this.epoch, {
          status: "QR_REQUIRED",
          credsJson: {},
          keysJson: {}
        });
        return { action: "REQUIRE_NEW_QR" };
      }

      await this.store.updateSessionAuthState(this.tenantId, this.sessionId, this.epoch, {
        status: "DEGRADED_RECONNECTING"
      });
      this.reconnectAttempt += 1;
      const base = Math.min(30_000, 500 * 2 ** (this.reconnectAttempt - 1));
      const jitter = Math.floor(base * 0.2);
      return { action: "RECONNECT", delayMs: base + jitter };
    } catch (err) {
      if (err instanceof FencingViolationError) {
        this.epoch = null;
        return { action: "STEP_DOWN_FENCED", reason: err.message };
      }
      throw err;
    }
  }

  /** Stamps the active fencingEpoch onto a Baileys upsert event before queue submission. */
  stampInbound(event: Omit<WhatsAppInboundEvent, "fencingEpoch" | "sessionId">): WhatsAppInboundEvent {
    if (this.epoch === null) {
      throw new FencingViolationError(`Cannot emit event without active session lease (${this.sessionId})`);
    }
    return {
      ...event,
      sessionId: this.sessionId,
      fencingEpoch: this.epoch
    };
  }
}
