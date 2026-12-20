import { z } from "zod";

export const InboundSourceSchema = z.enum(["baileys", "cloud_api"]);
export type InboundSource = z.infer<typeof InboundSourceSchema>;

export const InboundKindSchema = z.enum(["text", "voice_note", "image_receipt"]);
export type InboundKind = z.infer<typeof InboundKindSchema>;

export const WhatsAppInboundEventSchema = z.object({
  tenantId: z.string().min(1).max(64).regex(/^[a-zA-Z0-9_-]+$/),
  siteId: z.string().min(1).max(64).regex(/^[a-zA-Z0-9_-]+$/),
  chatJid: z.string().min(3).max(128),
  senderPhone: z.string().min(4).max(32),
  providerMessageId: z.string().min(1).max(128),
  messageTimestampMs: z.number().int().positive(),
  receivedAtMs: z.number().int().positive(),
  source: InboundSourceSchema,
  kind: InboundKindSchema,
  rawText: z.string().min(1).max(4000),
  attachmentUrl: z.string().url().optional(),
  fencingEpoch: z.number().int().positive().optional(),
  sessionId: z.string().min(1).max(64).optional(),
  // Optional structured override (e.g. extracted by STT/VLM before queue enqueue)
  structuredAction: z
    .object({
      eventType: z.enum(["DELIVERY_IN", "ISSUE_OUT", "VENDOR_INVOICE", "STOCK_AUDIT"]),
      materialCode: z.string().min(1).max(64),
      unit: z.enum(["bags", "tons", "pcs", "liters"]),
      quantity: z.number().nonnegative(),
      unitPriceMinor: z.number().int().nonnegative().optional(),
      invoicedAmountMinor: z.number().int().nonnegative().optional()
    })
    .optional()
});

export type WhatsAppInboundEvent = z.infer<typeof WhatsAppInboundEventSchema>;

export type ParsedSiteAction = {
  eventType: "DELIVERY_IN" | "ISSUE_OUT" | "VENDOR_INVOICE" | "STOCK_AUDIT";
  materialCode: string;
  unit: "bags" | "tons" | "pcs" | "liters";
  quantity: number;
  unitPriceMinor: number;
  invoicedAmountMinor: number;
};

export type MaterialBalance = {
  tenantId: string;
  siteId: string;
  materialCode: string;
  unit: string;
  onHandQty: number;
  verifiedReceivedQty: number;
  claimedBilledQty: number;
};

export type LedgerEntry = {
  entryId: string;
  tenantId: string;
  siteId: string;
  materialCode: string;
  providerMessageId: string;
  eventType: ParsedSiteAction["eventType"];
  deltaQty: number;
  balanceAfter: number;
  invoicedAmountMinor: number;
  expectedAmountMinor: number;
  leakageMinor: number;
  leakageReason: string | null;
  createdAtIso: string;
};

export type ProcessMessageResult =
  | { outcome: "APPLIED"; entries: LedgerEntry[] }
  | { outcome: "DUPLICATE_IGNORED"; providerMessageId: string }
  | { outcome: "BUFFERED_OUT_OF_ORDER"; providerMessageId: string; reason: string };

export type SessionStatus =
  | "DISCONNECTED"
  | "CONNECTING"
  | "QR_REQUIRED"
  | "CONNECTED"
  | "DEGRADED_RECONNECTING";

export type SessionRecord = {
  tenantId: string;
  sessionId: string;
  status: SessionStatus;
  credsJson: Record<string, unknown>;
  keysJson: Record<string, unknown>;
  fencingEpoch: number;
  leaseOwner: string | null;
  leaseExpiresAtMs: number | null;
};

export type DeadLetterClassification =
  | "POISON_SCHEMA"
  | "TRANSIENT_EXHAUSTED"
  | "FENCING_VIOLATION";

export type DeadLetterRecord = {
  dlqId: string;
  tenantId: string;
  siteId: string;
  providerMessageId: string;
  classification: DeadLetterClassification;
  attempts: number;
  errorMessage: string;
  payload: unknown;
  replayedAtIso: string | null;
  createdAtIso: string;
};

export class PoisonMessageError extends Error {
  readonly classification: DeadLetterClassification;
  constructor(message: string, classification: DeadLetterClassification = "POISON_SCHEMA") {
    super(message);
    this.name = "PoisonMessageError";
    this.classification = classification;
  }
}

export class FencingViolationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "FencingViolationError";
  }
}

export type FlushBufferedResult = {
  entries: LedgerEntry[];
  deadLetters: DeadLetterRecord[];
  nextFlushAtMs: number | null;
};

export interface LedgerStore {
  /**
   * Atomically register an inbound message, apply or hold for causal ordering,
   * update site balances, and detect revenue leakage inside one transaction.
   */
  ingestAndApplyOrdered(
    event: WhatsAppInboundEvent,
    action: ParsedSiteAction,
    options?: { reorderWindowMs?: number; holdOutOfOrder?: boolean }
  ): Promise<ProcessMessageResult>;

  /** Flush buffered out-of-order events whose causal holdback expired, returning any next wakeup timestamp. */
  flushReadyBuffered(
    tenantId: string,
    siteId: string,
    nowMs: number,
    reorderWindowMs: number
  ): Promise<FlushBufferedResult>;

  getSiteSummary(
    tenantId: string,
    siteId: string
  ): Promise<{ balances: MaterialBalance[]; ledger: LedgerEntry[]; bufferedCount: number }>;

  recordDeadLetter(record: Omit<DeadLetterRecord, "dlqId" | "replayedAtIso" | "createdAtIso">): Promise<DeadLetterRecord>;
  listDeadLetters(tenantId?: string): Promise<DeadLetterRecord[]>;
  markDeadLetterReplayed(dlqId: string): Promise<DeadLetterRecord | null>;

  acquireOrRenewSessionLease(
    tenantId: string,
    sessionId: string,
    owner: string,
    ttlMs: number,
    nowMs?: number
  ): Promise<SessionRecord>;

  updateSessionAuthState(
    tenantId: string,
    sessionId: string,
    expectedEpoch: number,
    update: {
      status?: SessionStatus;
      credsJson?: Record<string, unknown>;
      keysJson?: Record<string, unknown>;
    }
  ): Promise<SessionRecord>;

  getSession(tenantId: string, sessionId: string): Promise<SessionRecord | null>;
}
