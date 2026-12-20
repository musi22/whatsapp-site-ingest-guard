import assert from "node:assert/strict";
import { createHmac } from "node:crypto";
import type { AddressInfo } from "node:net";
import { InMemoryLedgerStore } from "./db/in-memory-ledger.js";
import { InProcessShardDispatcher, SiteIngestionCoordinator } from "./queue/bullmq-coordinator.js";
import { createAppServer } from "./server.js";
import { BaileysSessionSupervisor } from "./wa/baileys-session-manager.js";

function signBody(body: string, secret: string): string {
  return `sha256=${createHmac("sha256", secret).update(body).digest("hex")}`;
}

async function runDemo(): Promise<void> {
  const store = new InMemoryLedgerStore();
  const config = { shardCount: 4, reorderWindowMs: 120, maxAttempts: 3, backoffDelayMs: 30 };
  const dispatcher = new InProcessShardDispatcher(config);
  const coordinator = new SiteIngestionCoordinator(store, dispatcher, config);
  dispatcher.attachCoordinator(coordinator);

  const webhookSecret = "demo-hmac-secret";
  const server = createAppServer({
    store,
    coordinator,
    webhookSecret,
    apiTokens: { "tok-builder-a": "builder-a", "tok-other": "builder-b" }
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  const baseUrl = `http://127.0.0.1:${port}`;

  try {
    const health = await fetch(`${baseUrl}/healthz`);
    assert.equal(health.status, 200);

    // 1. Out-of-order burst over real HTTP webhooks (ISSUE arrives BEFORE DELIVERY, older delivery ts)
    const now = Date.now();
    const events = [
      {
        tenantId: "builder-a",
        siteId: "site-101",
        chatJid: "120363001@g.us",
        senderPhone: "919800000001",
        providerMessageId: "msg-issue-2",
        messageTimestampMs: now - 10,
        receivedAtMs: now,
        source: "cloud_api",
        kind: "text",
        rawText: "ISSUE_OUT 40 bags cement @400"
      },
      {
        tenantId: "builder-a",
        siteId: "site-101",
        chatJid: "120363001@g.us",
        senderPhone: "919800000001",
        providerMessageId: "msg-delivery-1",
        messageTimestampMs: now - 30,
        receivedAtMs: now + 5,
        source: "cloud_api",
        kind: "text",
        rawText: "DELIVERY_IN 50 bags cement @400"
      },
      // Duplicate replay of msg-delivery-1 must be suppressed
      {
        tenantId: "builder-a",
        siteId: "site-101",
        chatJid: "120363001@g.us",
        senderPhone: "919800000001",
        providerMessageId: "msg-delivery-1",
        messageTimestampMs: now - 30,
        receivedAtMs: now + 8,
        source: "cloud_api",
        kind: "text",
        rawText: "DELIVERY_IN 50 bags cement @400"
      }
    ];

    for (const ev of events) {
      const body = JSON.stringify(ev);
      const res = await fetch(`${baseUrl}/webhooks/whatsapp`, {
        method: "POST",
        headers: { "content-type": "application/json", "x-hub-signature-256": signBody(body, webhookSecret) },
        body
      });
      assert.equal(res.status, 202);
    }

    // Wait for delayed causal flush timer to drain buffered burst in timestamp order
    await new Promise((r) => setTimeout(r, 350));

    // 2. Vendor invoice exceeding verified GRN triggers revenue leakage detection
    const overbillBody = JSON.stringify({
      tenantId: "builder-a",
      siteId: "site-101",
      chatJid: "120363001@g.us",
      senderPhone: "919800000001",
      providerMessageId: "msg-invoice-3",
      messageTimestampMs: Date.now() - 200,
      receivedAtMs: Date.now(),
      source: "cloud_api",
      kind: "text",
      rawText: "VENDOR_INVOICE 60 bags cement @400 total 24000"
    });
    const invRes = await fetch(`${baseUrl}/webhooks/whatsapp`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "x-hub-signature-256": signBody(overbillBody, webhookSecret)
      },
      body: overbillBody
    });
    assert.equal(invRes.status, 202);
    await dispatcher.drain();

    // 3. Cross-tenant access fails closed (403) while owner tenant reads exact state (200)
    const crossRes = await fetch(`${baseUrl}/sites/builder-a/site-101/summary`, {
      headers: { authorization: "Bearer tok-other" }
    });
    assert.equal(crossRes.status, 403);

    const summaryRes = await fetch(`${baseUrl}/sites/builder-a/site-101/summary`, {
      headers: { authorization: "Bearer tok-builder-a" }
    });
    assert.equal(summaryRes.status, 200);
    const summary = (await summaryRes.json()) as {
      balances: Array<{ onHandQty: number; verifiedReceivedQty: number; claimedBilledQty: number }>;
      ledger: Array<{ providerMessageId: string; leakageMinor: number; leakageReason: string | null }>;
      bufferedCount: number;
    };

    assert.equal(summary.bufferedCount, 0);
    assert.equal(summary.balances[0]?.onHandQty, 10);
    assert.equal(summary.ledger.map((e) => e.providerMessageId).join(","), "msg-delivery-1,msg-issue-2,msg-invoice-3");
    assert.equal(summary.ledger[1]?.leakageMinor, 0); // issue against ordered delivery = zero false leakage
    assert.equal(summary.ledger[2]?.leakageMinor, 400_000); // 10 overbilled bags = 4,000 INR

    // 4. Split-brain Baileys lease check
    const podA = new BaileysSessionSupervisor(store, "builder-a", "wa-live", "pod-a", 50);
    await podA.acquireLease(1_000);
    const podB = new BaileysSessionSupervisor(store, "builder-a", "wa-live", "pod-b", 5_000);
    await podB.acquireLease(1_100);
    const staleAttempt = await podA.handleConnectionUpdate({ state: "open", creds: { me: "old" } });
    assert.ok("action" in staleAttempt && staleAttempt.action === "STEP_DOWN_FENCED");

    console.log("LIVE E2E DEMO PASSED:");
    console.log(
      JSON.stringify(
        {
          orderedExecution: summary.ledger.map((l) => l.providerMessageId),
          onHandBags: summary.balances[0]?.onHandQty,
          detectedLeakageInr: (summary.ledger[2]?.leakageMinor ?? 0) / 100,
          leakageReason: summary.ledger[2]?.leakageReason,
          crossTenantBlockedStatus: crossRes.status,
          baileysSplitBrainStatus: staleAttempt.action
        },
        null,
        2
      )
    );
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await dispatcher.close();
  }
}

runDemo().catch((err) => {
  console.error("Demo failed:", err);
  process.exit(1);
});
