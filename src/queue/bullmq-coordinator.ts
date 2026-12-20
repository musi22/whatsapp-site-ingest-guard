import { Queue, UnrecoverableError, Worker, type ConnectionOptions, type Job } from "bullmq";
import { parseSiteAction } from "../domain/parser-and-leakage.js";
import {
  AuthorizationError,
  FencingViolationError,
  FlushBufferedResult,
  LedgerStore,
  PoisonMessageError,
  ProcessMessageResult,
  WhatsAppInboundEvent,
  WhatsAppInboundEventSchema
} from "../types.js";

export type IngestJobPayload =
  | { kind: "INGEST_MESSAGE"; event: WhatsAppInboundEvent }
  | { kind: "FLUSH_BUFFERED"; tenantId: string; siteId: string };

export interface ShardDispatcher {
  enqueue(
    shardIndex: number,
    jobName: string,
    payload: IngestJobPayload,
    options: { jobId: string; delayMs?: number }
  ): Promise<void>;
  close(): Promise<void>;
}

/** Deterministic FNV-1a 32-bit hash for consistent per-site BullMQ shard routing. */
export function computeSiteShard(tenantId: string, siteId: string, shardCount: number): number {
  const input = `${tenantId}:${siteId}`;
  let hash = 0x811c9dc5;
  for (let i = 0; i < input.length; i += 1) {
    hash ^= input.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193);
  }
  return (hash >>> 0) % shardCount;
}

/** BullMQ forbids ':' in custom jobId; sanitize deterministically. */
export function sanitizeBullMqJobId(raw: string): string {
  return raw.replace(/[^a-zA-Z0-9_-]/g, "_").slice(0, 120);
}

export type CoordinatorConfig = {
  shardCount: number;
  reorderWindowMs: number;
  maxAttempts: number;
  backoffDelayMs: number;
  queuePrefix?: string;
};

/**
 * Coordinates sharded BullMQ ingestion, causal reorder flushes, retry classification,
 * and durable PostgreSQL dead-letter recording.
 */
export class SiteIngestionCoordinator {
  constructor(
    private readonly store: LedgerStore,
    private readonly dispatcher: ShardDispatcher,
    private readonly config: CoordinatorConfig
  ) {}

  async enqueueInbound(rawEvent: unknown): Promise<{ shard: number; jobId: string; event: WhatsAppInboundEvent }> {
    const parsed = WhatsAppInboundEventSchema.safeParse(rawEvent);
    if (!parsed.success) {
      throw new PoisonMessageError(`Schema validation failed: ${parsed.error.message}`);
    }
    const event = parsed.data;
    const shard = computeSiteShard(event.tenantId, event.siteId, this.config.shardCount);
    const jobId = sanitizeBullMqJobId(`ingest_${event.tenantId}_${event.providerMessageId}`);
    await this.dispatcher.enqueue(shard, "ingest-message", { kind: "INGEST_MESSAGE", event }, { jobId });
    return { shard, jobId, event };
  }

  async replayDeadLetter(
    dlqId: string,
    authorizedTenantId?: string
  ): Promise<{ jobId: string; shard: number }> {
    const records = await this.store.listDeadLetters(
      authorizedTenantId && authorizedTenantId !== "*" ? authorizedTenantId : undefined
    );
    const target = records.find((r) => r.dlqId === dlqId);
    if (!target) {
      if (authorizedTenantId && authorizedTenantId !== "*") {
        const all = await this.store.listDeadLetters();
        if (all.some((r) => r.dlqId === dlqId)) {
          throw new AuthorizationError(`Cross-tenant DLQ replay denied for ${dlqId}`, 403);
        }
      }
      throw new Error(`Dead-letter record ${dlqId} not found`);
    }
    const parsed = WhatsAppInboundEventSchema.safeParse(target.payload);
    if (!parsed.success) {
      throw new PoisonMessageError(`Cannot replay invalid DLQ payload ${dlqId}: ${parsed.error.message}`);
    }
    const event = parsed.data;
    const shard = computeSiteShard(event.tenantId, event.siteId, this.config.shardCount);
    const jobId = sanitizeBullMqJobId(`replay_${event.tenantId}_${event.providerMessageId}_${Date.now()}`);
    await this.dispatcher.enqueue(shard, "ingest-message", { kind: "INGEST_MESSAGE", event }, { jobId });
    await this.store.markDeadLetterReplayed(dlqId);
    return { jobId, shard };
  }

  /**
   * Executes one BullMQ shard job. Wrap permanent domain/schema/fencing errors
   * in BullMQ UnrecoverableError so transient Postgres/Redis blips retry with
   * backoff while poison payloads route straight to DLQ.
   */
  async handleJob(
    payload: IngestJobPayload,
    meta: { attemptsMade: number; maxAttempts?: number; nowMs?: number }
  ): Promise<ProcessMessageResult | ({ outcome: "FLUSHED" } & FlushBufferedResult)> {
    const maxAttempts = meta.maxAttempts ?? this.config.maxAttempts;
    const nowMs = meta.nowMs ?? Date.now();

    if (payload.kind === "FLUSH_BUFFERED") {
      const flushResult = await this.store.flushReadyBuffered(
        payload.tenantId,
        payload.siteId,
        nowMs,
        this.config.reorderWindowMs
      );
      if (flushResult.nextFlushAtMs !== null) {
        const shard = computeSiteShard(payload.tenantId, payload.siteId, this.config.shardCount);
        const delayMs = Math.max(20, flushResult.nextFlushAtMs - nowMs + 10);
        const nextJobId = sanitizeBullMqJobId(
          `flush_${payload.tenantId}_${payload.siteId}_${flushResult.nextFlushAtMs}`
        );
        await this.dispatcher.enqueue(
          shard,
          "flush-buffered",
          { kind: "FLUSH_BUFFERED", tenantId: payload.tenantId, siteId: payload.siteId },
          { jobId: nextJobId, delayMs }
        );
      }
      return { outcome: "FLUSHED", ...flushResult };
    }

    const { event } = payload;
    try {
      const action = parseSiteAction(event);
      const result = await this.store.ingestAndApplyOrdered(event, action, {
        reorderWindowMs: this.config.reorderWindowMs,
        holdOutOfOrder: this.config.reorderWindowMs > 0
      });

      if (result.outcome === "BUFFERED_OUT_OF_ORDER") {
        const shard = computeSiteShard(event.tenantId, event.siteId, this.config.shardCount);
        const flushAtMs = event.messageTimestampMs + this.config.reorderWindowMs;
        const delayMs = Math.max(20, flushAtMs - nowMs + 10);
        const flushJobId = sanitizeBullMqJobId(
          `flush_${event.tenantId}_${event.siteId}_${flushAtMs}`
        );
        await this.dispatcher.enqueue(
          shard,
          "flush-buffered",
          { kind: "FLUSH_BUFFERED", tenantId: event.tenantId, siteId: event.siteId },
          { jobId: flushJobId, delayMs }
        );
      }
      return result;
    } catch (err) {
      if (err instanceof PoisonMessageError || err instanceof FencingViolationError) {
        const classification =
          err instanceof FencingViolationError ? "FENCING_VIOLATION" : err.classification;
        await this.store.recordDeadLetter({
          tenantId: event.tenantId,
          siteId: event.siteId,
          providerMessageId: event.providerMessageId,
          classification,
          attempts: meta.attemptsMade + 1,
          errorMessage: err.message,
          payload: event
        });
        throw new UnrecoverableError(err.message);
      }

      if (meta.attemptsMade + 1 >= maxAttempts) {
        const msg = err instanceof Error ? err.message : String(err);
        await this.store.recordDeadLetter({
          tenantId: event.tenantId,
          siteId: event.siteId,
          providerMessageId: event.providerMessageId,
          classification: "TRANSIENT_EXHAUSTED",
          attempts: meta.attemptsMade + 1,
          errorMessage: msg,
          payload: event
        });
      }
      throw err;
    }
  }
}

/**
 * Real BullMQ shard cluster: creates `shardCount` queues (`concurrency: 1` per worker)
 * so every event for the same `tenantId:siteId` executes serially without head-of-line
 * blocking across unrelated sites, and works cleanly in OSS BullMQ without BullMQ Pro groups.
 */
export class BullMqShardDispatcher implements ShardDispatcher {
  private readonly queues: Queue<IngestJobPayload>[];
  private readonly workers: Worker<IngestJobPayload>[] = [];

  constructor(
    connection: ConnectionOptions,
    private readonly config: CoordinatorConfig
  ) {
    const prefix = config.queuePrefix ?? "pyrock-wa";
    this.queues = Array.from({ length: config.shardCount }, (_, shard) => {
      return new Queue<IngestJobPayload>(`site-ingest-shard-${shard}`, {
        connection,
        prefix,
        defaultJobOptions: {
          attempts: config.maxAttempts,
          backoff: { type: "exponential", delay: config.backoffDelayMs },
          removeOnComplete: 500,
          removeOnFail: false
        }
      });
    });
  }

  startWorkers(connection: ConnectionOptions, coordinator: SiteIngestionCoordinator): void {
    const prefix = this.config.queuePrefix ?? "pyrock-wa";
    for (let shard = 0; shard < this.config.shardCount; shard += 1) {
      const worker = new Worker<IngestJobPayload>(
        `site-ingest-shard-${shard}`,
        async (job: Job<IngestJobPayload>) => {
          return coordinator.handleJob(job.data, {
            attemptsMade: job.attemptsMade,
            maxAttempts: job.opts.attempts ?? this.config.maxAttempts
          });
        },
        {
          connection,
          prefix,
          concurrency: 1 // Linearizes site ingestion within each shard
        }
      );
      this.workers.push(worker);
    }
  }

  async enqueue(
    shardIndex: number,
    jobName: string,
    payload: IngestJobPayload,
    options: { jobId: string; delayMs?: number }
  ): Promise<void> {
    const queue = this.queues[shardIndex];
    if (!queue) {
      throw new Error(`Invalid shardIndex=${shardIndex}`);
    }
    const jobOpts =
      options.delayMs !== undefined
        ? { jobId: options.jobId, delay: options.delayMs }
        : { jobId: options.jobId };
    await queue.add(jobName, payload, jobOpts);
  }

  async close(): Promise<void> {
    await Promise.all(this.workers.map((w) => w.close()));
    await Promise.all(this.queues.map((q) => q.close()));
  }
}
