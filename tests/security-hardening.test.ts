import { createHmac } from "node:crypto";
import type { AddressInfo } from "node:net";
import { UnrecoverableError } from "bullmq";
import { describe, expect, it } from "vitest";
import { InMemoryLedgerStore } from "../src/db/in-memory-ledger.js";
import { evaluateSiteTransition, parseSiteAction } from "../src/domain/parser-and-leakage.js";
import {
  SiteIngestionCoordinator,
  type IngestJobPayload,
  type ShardDispatcher
} from "../src/queue/bullmq-coordinator.js";
import { createAppServer, verifyWebhookSignature } from "../src/server.js";
import { SafeHttpsUrlSchema, WhatsAppInboundEventSchema } from "../src/types.js";
import { BaileysSessionSupervisor, normalizeCloudWebhook } from "../src/wa/baileys-session-manager.js";

class ImmediateTestDispatcher implements ShardDispatcher {
  coordinator?: SiteIngestionCoordinator;
  async enqueue(_shard: number, _name: string, payload: IngestJobPayload): Promise<void> {
    if (this.coordinator && payload.kind === "INGEST_MESSAGE") {
      await this.coordinator.handleJob(payload, { attemptsMade: 0 });
    }
  }
  async close(): Promise<void> {
    return;
  }
}

describe("Security hardening & adversarial edge cases", () => {
  it("blocks SSRF private/loopback/file URLs and credentials in attachmentUrl", () => {
    const blockedUrls = [
      "http://media.example.com/photo.jpg", // plaintext HTTP rejected
      "file:///etc/passwd",
      "https://localhost:3000/secret",
      "https://127.0.0.1/admin",
      "https://169.254.169.254/latest/meta-data/",
      "https://10.0.0.15/internal",
      "https://172.16.0.4/internal",
      "https://192.168.1.1/router",
      "https://[::1]/loopback",
      "https://user:pass@cdn.example.com/receipt.jpg"
    ];

    for (const url of blockedUrls) {
      expect(SafeHttpsUrlSchema.safeParse(url).success, `expected SSRF block for ${url}`).toBe(false);
    }
    expect(SafeHttpsUrlSchema.safeParse("https://media.pyrock.ai/receipts/img-42.jpg").success).toBe(true);
  });

  it("enforces tenant-scoped Bearer tokens and blocks cross-tenant summary reads & DLQ replays", async () => {
    const store = new InMemoryLedgerStore();
    const dispatcher = new ImmediateTestDispatcher();
    const coordinator = new SiteIngestionCoordinator(store, dispatcher, {
      shardCount: 4,
      reorderWindowMs: 0,
      maxAttempts: 3,
      backoffDelayMs: 50
    });
    dispatcher.coordinator = coordinator;

    // Seed data and a DLQ item for tenant-b
    await coordinator.enqueueInbound({
      tenantId: "tenant-b",
      siteId: "site-secret",
      chatJid: "c@g.us",
      senderPhone: "919800000002",
      providerMessageId: "tb-good-1",
      messageTimestampMs: 1_000,
      receivedAtMs: 1_010,
      source: "cloud_api",
      kind: "text",
      rawText: "DELIVERY_IN 25 bags cement @400"
    });
    const tbDlq = await store.recordDeadLetter({
      tenantId: "tenant-b",
      siteId: "site-secret",
      providerMessageId: "tb-dlq-1",
      classification: "TRANSIENT_EXHAUSTED",
      attempts: 3,
      errorMessage: "DB timeout",
      payload: {
        tenantId: "tenant-b",
        siteId: "site-secret",
        chatJid: "c@g.us",
        senderPhone: "919800000002",
        providerMessageId: "tb-dlq-1",
        messageTimestampMs: 1_100,
        receivedAtMs: 1_110,
        source: "cloud_api",
        kind: "text",
        rawText: "DELIVERY_IN 10 bags cement @400"
      }
    });

    const server = createAppServer({
      store,
      coordinator,
      webhookSecret: "sec-123",
      apiTokens: {
        "tok-tenant-a": "tenant-a",
        "tok-admin": "*"
      },
      maxBodyBytes: 512
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address() as AddressInfo;
    const baseUrl = `http://127.0.0.1:${addr.port}`;

    try {
      // Missing/invalid Bearer token fails closed with 401
      const unauth = await fetch(`${baseUrl}/sites/tenant-b/site-secret/summary`);
      expect(unauth.status).toBe(401);

      const badTok = await fetch(`${baseUrl}/sites/tenant-b/site-secret/summary`, {
        headers: { authorization: "Bearer wrong-token" }
      });
      expect(badTok.status).toBe(401);

      // Tenant A cannot read Tenant B summary or DLQ or replay Tenant B DLQ
      const crossSummary = await fetch(`${baseUrl}/sites/tenant-b/site-secret/summary`, {
        headers: { authorization: "Bearer tok-tenant-a" }
      });
      expect(crossSummary.status).toBe(403);

      const crossDlqQuery = await fetch(`${baseUrl}/dlq?tenantId=tenant-b`, {
        headers: { authorization: "Bearer tok-tenant-a" }
      });
      expect(crossDlqQuery.status).toBe(403);

      // Unscoped GET /dlq as Tenant A is automatically clamped to Tenant A (never leaks Tenant B!)
      const scopedDlq = await fetch(`${baseUrl}/dlq`, {
        headers: { authorization: "Bearer tok-tenant-a" }
      });
      expect(scopedDlq.status).toBe(200);
      const scopedJson = (await scopedDlq.json()) as { records: unknown[] };
      expect(scopedJson.records).toHaveLength(0);

      const crossReplay = await fetch(`${baseUrl}/dlq/${tbDlq.dlqId}/replay`, {
        method: "POST",
        headers: { authorization: "Bearer tok-tenant-a" }
      });
      expect(crossReplay.status).toBe(403);

      // Admin token can read & replay cleanly
      const adminReplay = await fetch(`${baseUrl}/dlq/${tbDlq.dlqId}/replay`, {
        method: "POST",
        headers: { authorization: "Bearer tok-admin" }
      });
      expect(adminReplay.status).toBe(202);

      // Non-JSON content-type, oversized DoS body (413), and invalid query param tenantId
      const badCt = await fetch(`${baseUrl}/webhooks/whatsapp`, {
        method: "POST",
        headers: { "content-type": "text/plain" },
        body: "{}"
      });
      expect(badCt.status).toBe(415);

      const oversizedBody = JSON.stringify({ pad: "x".repeat(600) });
      const oversizedSig = `sha256=${createHmac("sha256", "sec-123").update(oversizedBody).digest("hex")}`;
      const dosRes = await fetch(`${baseUrl}/webhooks/whatsapp`, {
        method: "POST",
        headers: { "content-type": "application/json", "x-hub-signature-256": oversizedSig },
        body: oversizedBody
      });
      expect(dosRes.status).toBe(413);

      const badQueryBody = JSON.stringify({ entry: [] });
      const badQuerySig = `sha256=${createHmac("sha256", "sec-123").update(badQueryBody).digest("hex")}`;
      const badTenantRes = await fetch(`${baseUrl}/webhooks/whatsapp?tenantId=../etc`, {
        method: "POST",
        headers: { "content-type": "application/json", "x-hub-signature-256": badQuerySig },
        body: badQueryBody
      });
      expect(badTenantRes.status).toBe(400);
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("rejects non-hex signatures, prototype pollution in Cloud routing, and future watermark-poisoning timestamps", async () => {
    expect(
      verifyWebhookSignature(Buffer.from("{}"), "sha256=zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz", "sec")
    ).toBe(false);

    // Prototype keys like "__proto__" / "toString" / "constructor" must not read Object.prototype
    const normalized = normalizeCloudWebhook(
      {
        entry: [
          {
            changes: [
              {
                value: {
                  messages: [
                    {
                      id: "m-proto",
                      from: "toString",
                      timestamp: "1766200000",
                      type: "text",
                      text: { body: "DELIVERY_IN 5 bags cement @400" }
                    }
                  ]
                }
              }
            ]
          }
        ]
      },
      { tenantId: "t1", siteIdByPhone: { "9199": "site-1" }, defaultSiteId: "safe-default" },
      1_000
    );
    expect(normalized[0]?.siteId).toBe("safe-default");

    // Reject far-future messageTimestampMs (prevents 1-year delayed job & watermark poisoning)
    const store = new InMemoryLedgerStore();
    const dispatcher = new ImmediateTestDispatcher();
    const coordinator = new SiteIngestionCoordinator(store, dispatcher, {
      shardCount: 4,
      reorderWindowMs: 400,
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
            providerMessageId: "future-skew-1",
            messageTimestampMs: 1_000 + 3_600_000, // 1 hour in the future
            receivedAtMs: 1_000,
            source: "baileys",
            kind: "text",
            rawText: "DELIVERY_IN 10 bags cement @400"
          }
        },
        { attemptsMade: 0 }
      )
    ).rejects.toBeInstanceOf(UnrecoverableError);
  });

  it("blocks forged higher/missing Baileys fencingEpoch, preserves IEEE-754 qty precision, and masks phone PII in errors", async () => {
    const store = new InMemoryLedgerStore();
    const sup = new BaileysSessionSupervisor(store, "t1", "wa-sec", "pod-1", 10_000);
    await sup.acquireLease(1_000);

    // Forged FUTURE epoch (99 > 1) and omitted epoch with active sessionId must both fail closed
    const forgedFuture = {
      tenantId: "t1",
      siteId: "s1",
      chatJid: "c@g.us",
      senderPhone: "919876543210",
      providerMessageId: "forged-epoch-99",
      messageTimestampMs: 1_000,
      receivedAtMs: 1_010,
      source: "baileys" as const,
      kind: "text" as const,
      rawText: "DELIVERY_IN 10 bags cement @400",
      sessionId: "wa-sec",
      fencingEpoch: 99
    };
    await expect(store.ingestAndApplyOrdered(forgedFuture, parseSiteAction(forgedFuture))).rejects.toThrow(
      "Fencing mismatch"
    );

    const omittedEpoch = {
      ...forgedFuture,
      providerMessageId: "omitted-epoch",
      fencingEpoch: undefined
    };
    delete omittedEpoch.fencingEpoch;
    await expect(store.ingestAndApplyOrdered(omittedEpoch, parseSiteAction(omittedEpoch))).rejects.toThrow(
      "Fencing mismatch"
    );

    // IEEE-754 precision: 0.3 - 0.1 - 0.2 must land cleanly on 0 without NEGATIVE_STOCK_ISSUE
    const ev1 = WhatsAppInboundEventSchema.parse({
      tenantId: "t1",
      siteId: "s-float",
      chatJid: "c@g.us",
      senderPhone: "919876543210",
      providerMessageId: "f1",
      messageTimestampMs: 1_000,
      receivedAtMs: 1_010,
      source: "cloud_api",
      kind: "text",
      rawText: "DELIVERY_IN 0.3 tons steel_rod @6500"
    });
    const ev2 = { ...ev1, providerMessageId: "f2", rawText: "ISSUE_OUT 0.1 tons steel_rod @6500" };
    const ev3 = { ...ev1, providerMessageId: "f3", rawText: "ISSUE_OUT 0.2 tons steel_rod @6500" };

    await store.ingestAndApplyOrdered(ev1, parseSiteAction(ev1));
    await store.ingestAndApplyOrdered(ev2, parseSiteAction(ev2));
    const r3 = await store.ingestAndApplyOrdered(ev3, parseSiteAction(ev3));
    expect(r3.outcome).toBe("APPLIED");
    if (r3.outcome === "APPLIED") {
      expect(r3.entries[0]?.balanceAfter).toBe(0);
      expect(r3.entries[0]?.leakageMinor).toBe(0);
    }

    // Zero-quantity phantom invoice flagged cleanly
    const phantom = evaluateSiteTransition(undefined, "t1", "s-float", {
      eventType: "VENDOR_INVOICE",
      materialCode: "cement",
      unit: "bags",
      quantity: 0,
      unitPriceMinor: 40_000,
      invoicedAmountMinor: 50_000
    });
    expect(phantom.leakageMinor).toBe(50_000);
    expect(phantom.leakageReason).toContain("PHANTOM_ZERO_QTY_INVOICE");

    // Phone PII masked in unparseable message errors
    expect(() =>
      parseSiteAction({
        ...ev1,
        providerMessageId: "bad-pii",
        rawText: "hello world"
      })
    ).toThrow("********3210");
  });
});
