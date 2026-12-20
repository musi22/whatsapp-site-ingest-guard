import { UnrecoverableError } from "bullmq";
import { describe, expect, it } from "vitest";
import { InMemoryLedgerStore } from "../src/db/in-memory-ledger.js";
import {
  computeSiteShard,
  InProcessShardDispatcher,
  parseRedisConnectionOptions,
  sanitizeBullMqJobId,
  SiteIngestionCoordinator,
  type IngestJobPayload,
  type ShardDispatcher
} from "../src/queue/bullmq-coordinator.js";
import { BaileysSessionSupervisor } from "../src/wa/baileys-session-manager.js";

class CapturingDispatcher implements ShardDispatcher {
  readonly jobs: Array<{ shard: number; name: string; payload: IngestJobPayload; jobId: string; delayMs?: number }> =
    [];

  async enqueue(
    shardIndex: number,
    jobName: string,
    payload: IngestJobPayload,
    options: { jobId: string; delayMs?: number }
  ): Promise<void> {
    const exists = this.jobs.some((j) => j.jobId === options.jobId);
    if (exists) {
      return;
    }
    this.jobs.push({
      shard: shardIndex,
      name: jobName,
      payload,
      jobId: options.jobId,
      ...(options.delayMs !== undefined ? { delayMs: options.delayMs } : {})
    });
  }

  async close(): Promise<void> {
    return;
  }
}

describe("BullMQ sharding, DLQ classification, and Baileys split-brain fencing", () => {
  it("routes all messages for the same site to one deterministic shard and strips colons from jobIds", async () => {
    const store = new InMemoryLedgerStore();
    const dispatcher = new CapturingDispatcher();
    const coordinator = new SiteIngestionCoordinator(store, dispatcher, {
      shardCount: 8,
      reorderWindowMs: 0,
      maxAttempts: 4,
      backoffDelayMs: 250
    });

    const first = await coordinator.enqueueInbound({
      tenantId: "t1",
      siteId: "site-77",
      chatJid: "120363009@g.us",
      senderPhone: "919900000001",
      providerMessageId: "wamid:colon:123",
      messageTimestampMs: 2_000,
      receivedAtMs: 2_010,
      source: "baileys",
      kind: "text",
      rawText: "DELIVERY_IN 20 bags cement @400"
    });
    const second = await coordinator.enqueueInbound({
      tenantId: "t1",
      siteId: "site-77",
      chatJid: "120363009@g.us",
      senderPhone: "919900000001",
      providerMessageId: "wamid:colon:124",
      messageTimestampMs: 2_050,
      receivedAtMs: 2_060,
      source: "baileys",
      kind: "text",
      rawText: "ISSUE_OUT 5 bags cement @400"
    });

    expect(first.shard).toBe(computeSiteShard("t1", "site-77", 8));
    expect(second.shard).toBe(first.shard);
    expect(first.jobId.includes(":")).toBe(false);
    expect(sanitizeBullMqJobId("a:b/c")).toBe("a_b_c");
  });

  it("wraps poison messages in BullMQ UnrecoverableError, records DLQ, and exhausts transient retries cleanly", async () => {
    let failDb = false;
    const store = new InMemoryLedgerStore({
      afterBalanceWrite: () => {
        if (failDb) {
          throw new Error("ECONNRESET postgres");
        }
      }
    });
    const dispatcher = new CapturingDispatcher();
    const coordinator = new SiteIngestionCoordinator(store, dispatcher, {
      shardCount: 4,
      reorderWindowMs: 0,
      maxAttempts: 3,
      backoffDelayMs: 50
    });

    await expect(
      coordinator.handleJob(
        {
          kind: "INGEST_MESSAGE",
          event: {
            tenantId: "t1",
            siteId: "s1",
            chatJid: "c@g.us",
            senderPhone: "919800000001",
            providerMessageId: "bad-msg-1",
            messageTimestampMs: 1_000,
            receivedAtMs: 1_005,
            source: "baileys",
            kind: "text",
            rawText: "random unparseable whatsapp chatter"
          }
        },
        { attemptsMade: 0 }
      )
    ).rejects.toBeInstanceOf(UnrecoverableError);

    failDb = true;
    const transientPayload: IngestJobPayload = {
      kind: "INGEST_MESSAGE",
      event: {
        tenantId: "t1",
        siteId: "s1",
        chatJid: "c@g.us",
        senderPhone: "919800000001",
        providerMessageId: "transient-1",
        messageTimestampMs: 1_100,
        receivedAtMs: 1_110,
        source: "baileys",
        kind: "text",
        rawText: "DELIVERY_IN 10 bags cement @400"
      }
    };

    // Final attempt (attemptsMade=2 with maxAttempts=3) records TRANSIENT_EXHAUSTED DLQ entry
    await expect(coordinator.handleJob(transientPayload, { attemptsMade: 2, maxAttempts: 3 })).rejects.toThrow(
      "ECONNRESET"
    );

    const dlq = await store.listDeadLetters("t1");
    expect(dlq).toHaveLength(2);
    const transientDlq = dlq.find((d) => d.providerMessageId === "transient-1")!;
    expect(transientDlq.classification).toBe("TRANSIENT_EXHAUSTED");

    // Once DB recovers, DLQ replay enqueues cleanly and marks replayedAtIso
    failDb = false;
    await coordinator.replayDeadLetter(transientDlq.dlqId);
    const updatedDlq = (await store.listDeadLetters("t1")).find((d) => d.dlqId === transientDlq.dlqId);
    expect(updatedDlq?.replayedAtIso).not.toBeNull();
    expect(dispatcher.jobs.some((j) => j.jobId.startsWith("replay_t1_transient-1_"))).toBe(true);
  });

  it("fences out a split-brain Baileys worker after lease expiry and rejects its stale messages", async () => {
    const store = new InMemoryLedgerStore();
    const dispatcher = new CapturingDispatcher();
    const coordinator = new SiteIngestionCoordinator(store, dispatcher, {
      shardCount: 4,
      reorderWindowMs: 0,
      maxAttempts: 3,
      backoffDelayMs: 50
    });

    const workerA = new BaileysSessionSupervisor(store, "t1", "wa-main", "pod-a", 1_000);
    const workerB = new BaileysSessionSupervisor(store, "t1", "wa-main", "pod-b", 1_000);

    const leaseA = await workerA.acquireLease(10_000);
    expect(leaseA.fencingEpoch).toBe(1);

    // While leaseA is active, workerB cannot steal the session
    await expect(workerB.acquireLease(10_500)).rejects.toThrow("actively leased by pod-a");

    // After TTL expiry (t=11_500), workerB acquires epoch=2
    const leaseB = await workerB.acquireLease(11_500);
    expect(leaseB.fencingEpoch).toBe(2);

    // Any stale event stamped by workerA before noticing lease loss is fenced & dead-lettered
    const staleEvent = workerA.stampInbound({
      tenantId: "t1",
      siteId: "s1",
      chatJid: "c@g.us",
      senderPhone: "919800000001",
      providerMessageId: "stale-worker-a-1",
      messageTimestampMs: 12_000,
      receivedAtMs: 12_010,
      source: "baileys",
      kind: "text",
      rawText: "DELIVERY_IN 10 bags cement @400"
    });

    await expect(
      coordinator.handleJob({ kind: "INGEST_MESSAGE", event: staleEvent }, { attemptsMade: 0 })
    ).rejects.toBeInstanceOf(UnrecoverableError);

    const dlq = await store.listDeadLetters("t1");
    expect(dlq[0]?.classification).toBe("FENCING_VIOLATION");

    // WorkerA auth update steps down on CAS epoch conflict
    const stepDown = await workerA.handleConnectionUpdate({ state: "open", creds: { me: "stale" } });
    expect("action" in stepDown && stepDown.action).toBe("STEP_DOWN_FENCED");

    // WorkerB handles 401 loggedOut by wiping creds & requiring fresh QR
    const logoutDecision = await workerB.handleConnectionUpdate({ state: "close", statusCode: 401 });
    expect(logoutDecision).toEqual({ action: "REQUIRE_NEW_QR" });
    const sess = await store.getSession("t1", "wa-main");
    expect(sess?.status).toBe("QR_REQUIRED");
    expect(sess?.credsJson).toEqual({});
  });

  it("schedules delayed causal flushes and chains nextFlushAtMs without stranding staggered messages", async () => {
    const store = new InMemoryLedgerStore();
    const dispatcher = new CapturingDispatcher();
    const coordinator = new SiteIngestionCoordinator(store, dispatcher, {
      shardCount: 4,
      reorderWindowMs: 400,
      maxAttempts: 3,
      backoffDelayMs: 50
    });

    const m1 = {
      tenantId: "t1",
      siteId: "s-chain",
      chatJid: "c@g.us",
      senderPhone: "919800000001",
      providerMessageId: "chain-1",
      messageTimestampMs: 1_000,
      receivedAtMs: 1_010,
      source: "baileys" as const,
      kind: "text" as const,
      rawText: "DELIVERY_IN 25 bags cement @400"
    };
    const m2 = {
      ...m1,
      providerMessageId: "chain-2",
      messageTimestampMs: 1_050,
      receivedAtMs: 1_060,
      rawText: "ISSUE_OUT 10 bags cement @400"
    };

    const r1 = await coordinator.handleJob(
      { kind: "INGEST_MESSAGE", event: m1 },
      { attemptsMade: 0, nowMs: 1_010 }
    );
    const r2 = await coordinator.handleJob(
      { kind: "INGEST_MESSAGE", event: m2 },
      { attemptsMade: 0, nowMs: 1_060 }
    );
    expect(r1.outcome).toBe("BUFFERED_OUT_OF_ORDER");
    expect(r2.outcome).toBe("BUFFERED_OUT_OF_ORDER");
    expect(dispatcher.jobs.map((j) => j.jobId)).toContain("flush_t1_s-chain_1400");
    expect(dispatcher.jobs.map((j) => j.jobId)).toContain("flush_t1_s-chain_1450");

    // Flushing at 1_400 applies m1 and keeps chaining nextFlushAtMs=1_450
    const f1 = await coordinator.handleJob(
      { kind: "FLUSH_BUFFERED", tenantId: "t1", siteId: "s-chain" },
      { attemptsMade: 0, nowMs: 1_400 }
    );
    expect(f1.outcome).toBe("FLUSHED");
    if (f1.outcome === "FLUSHED") {
      expect(f1.entries).toHaveLength(1);
      expect(f1.nextFlushAtMs).toBe(1_450);
    }

    const f2 = await coordinator.handleJob(
      { kind: "FLUSH_BUFFERED", tenantId: "t1", siteId: "s-chain" },
      { attemptsMade: 0, nowMs: 1_450 }
    );
    expect(f2.outcome).toBe("FLUSHED");
    if (f2.outcome === "FLUSHED") {
      expect(f2.entries).toHaveLength(1);
      expect(f2.nextFlushAtMs).toBeNull();
    }

    const sum = await store.getSiteSummary("t1", "s-chain");
    expect(sum.balances[0]?.onHandQty).toBe(15);
  });

  it("parses Redis URLs into per-Worker options and drains delayed jobs in InProcessShardDispatcher", async () => {
    const conn = parseRedisConnectionOptions("rediss://worker:secret@redis.internal:6380/2");
    expect(conn).toEqual({
      host: "redis.internal",
      port: 6380,
      username: "worker",
      password: "secret",
      db: 2,
      tls: {},
      maxRetriesPerRequest: null
    });

    const store = new InMemoryLedgerStore();
    const dispatcher = new InProcessShardDispatcher({ maxAttempts: 2, backoffDelayMs: 10 });
    const coordinator = new SiteIngestionCoordinator(store, dispatcher, {
      shardCount: 4,
      reorderWindowMs: 40,
      maxAttempts: 2,
      backoffDelayMs: 10
    });
    dispatcher.attachCoordinator(coordinator);

    const now = Date.now();
    await coordinator.enqueueInbound({
      tenantId: "t-live",
      siteId: "s-live",
      chatJid: "c@g.us",
      senderPhone: "919800000001",
      providerMessageId: "live-1",
      messageTimestampMs: now,
      receivedAtMs: now + 5,
      source: "cloud_api",
      kind: "text",
      rawText: "DELIVERY_IN 18 bags cement @400"
    });

    await new Promise((r) => setTimeout(r, 120));
    await dispatcher.close();

    const summary = await store.getSiteSummary("t-live", "s-live");
    expect(summary.balances[0]?.onHandQty).toBe(18);
  });
});
