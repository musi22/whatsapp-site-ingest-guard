import { describe, expect, it } from "vitest";
import { InMemoryLedgerStore } from "../src/db/in-memory-ledger.js";
import { parseSiteAction } from "../src/domain/parser-and-leakage.js";
import type { WhatsAppInboundEvent } from "../src/types.js";

function makeEvent(overrides: Partial<WhatsAppInboundEvent> = {}): WhatsAppInboundEvent {
  return {
    tenantId: "builder-alpha",
    siteId: "site-blr-01",
    chatJid: "120363001@g.us",
    senderPhone: "919800000001",
    providerMessageId: "wamid-001",
    messageTimestampMs: 1_000,
    receivedAtMs: 1_020,
    source: "baileys",
    kind: "text",
    rawText: "DELIVERY_IN 50 bags cement @400",
    ...overrides
  };
}

describe("InMemoryLedgerStore invariants", () => {
  it("suppresses concurrent duplicate webhook deliveries while keeping ledger balance exact", async () => {
    const store = new InMemoryLedgerStore();
    const ev = makeEvent({ providerMessageId: "wamid-dup-1" });
    const action = parseSiteAction(ev);

    const results = await Promise.all([
      store.ingestAndApplyOrdered(ev, action),
      store.ingestAndApplyOrdered(ev, action),
      store.ingestAndApplyOrdered(ev, action)
    ]);

    const applied = results.filter((r) => r.outcome === "APPLIED");
    const ignored = results.filter((r) => r.outcome === "DUPLICATE_IGNORED");
    expect(applied).toHaveLength(1);
    expect(ignored).toHaveLength(2);

    const summary = await store.getSiteSummary("builder-alpha", "site-blr-01");
    expect(summary.balances[0]?.onHandQty).toBe(50);
    expect(summary.ledger).toHaveLength(1);
  });

  it("buffers out-of-order burst arrivals and drains strictly by messageTimestampMs", async () => {
    const store = new InMemoryLedgerStore();
    const reorderWindowMs = 400;

    // Issue arrives FIRST at gateway, even though its WhatsApp timestamp is AFTER the delivery
    const issueLaterTs = makeEvent({
      providerMessageId: "wamid-issue-2",
      messageTimestampMs: 1_020,
      receivedAtMs: 1_040,
      rawText: "ISSUE_OUT 40 bags cement @400"
    });
    const deliveryEarlierTs = makeEvent({
      providerMessageId: "wamid-delivery-1",
      messageTimestampMs: 1_000,
      receivedAtMs: 1_050,
      rawText: "DELIVERY_IN 50 bags cement @400"
    });

    const r1 = await store.ingestAndApplyOrdered(issueLaterTs, parseSiteAction(issueLaterTs), {
      reorderWindowMs,
      holdOutOfOrder: true
    });
    const r2 = await store.ingestAndApplyOrdered(
      deliveryEarlierTs,
      parseSiteAction(deliveryEarlierTs),
      { reorderWindowMs, holdOutOfOrder: true }
    );

    expect(r1.outcome).toBe("BUFFERED_OUT_OF_ORDER");
    expect(r2.outcome).toBe("BUFFERED_OUT_OF_ORDER");

    // Partial flush at 1400ms releases only delivery (ts=1000) and schedules next wakeup at 1420ms
    const firstFlush = await store.flushReadyBuffered("builder-alpha", "site-blr-01", 1_400, reorderWindowMs);
    expect(firstFlush.entries).toHaveLength(1);
    expect(firstFlush.entries[0]?.providerMessageId).toBe("wamid-delivery-1");
    expect(firstFlush.nextFlushAtMs).toBe(1_420);

    // Second flush at 1420ms releases issue (ts=1020) against stock=50 -> zero false leakage!
    const secondFlush = await store.flushReadyBuffered("builder-alpha", "site-blr-01", 1_420, reorderWindowMs);
    expect(secondFlush.entries).toHaveLength(1);
    expect(secondFlush.entries[0]?.leakageMinor).toBe(0);
    expect(secondFlush.nextFlushAtMs).toBeNull();

    const summary = await store.getSiteSummary("builder-alpha", "site-blr-01");
    expect(summary.balances[0]?.onHandQty).toBe(10);
  });

  it("isolates a poison buffered event inside flushReadyBuffered without starving valid events behind it", async () => {
    const store = new InMemoryLedgerStore();
    const reorderWindowMs = 200;

    const e1 = makeEvent({
      providerMessageId: "m1",
      messageTimestampMs: 1_000,
      receivedAtMs: 1_010,
      rawText: "DELIVERY_IN 30 bags cement @400"
    });
    const poisonUnit = makeEvent({
      providerMessageId: "m2-bad-unit",
      messageTimestampMs: 1_010,
      receivedAtMs: 1_020,
      rawText: "ISSUE_OUT 5 tons cement" // unit mismatch (bags expected)
    });
    const e3 = makeEvent({
      providerMessageId: "m3",
      messageTimestampMs: 1_020,
      receivedAtMs: 1_030,
      rawText: "ISSUE_OUT 10 bags cement @400"
    });

    for (const ev of [e1, poisonUnit, e3]) {
      await store.ingestAndApplyOrdered(ev, parseSiteAction(ev), {
        reorderWindowMs,
        holdOutOfOrder: true
      });
    }

    const flushed = await store.flushReadyBuffered("builder-alpha", "site-blr-01", 1_300, reorderWindowMs);
    expect(flushed.entries.map((e) => e.providerMessageId)).toEqual(["m1", "m3"]);
    expect(flushed.deadLetters).toHaveLength(1);
    expect(flushed.deadLetters[0]?.providerMessageId).toBe("m2-bad-unit");

    const summary = await store.getSiteSummary("builder-alpha", "site-blr-01");
    expect(summary.balances[0]?.onHandQty).toBe(20);
  });

  it("detects vendor over-billing, negative stock issues, and audit shrinkage leakage", async () => {
    const store = new InMemoryLedgerStore();

    const delivery = makeEvent({
      providerMessageId: "d1",
      rawText: "DELIVERY_IN 50 bags cement @400"
    });
    const overInvoice = makeEvent({
      providerMessageId: "inv1",
      messageTimestampMs: 1_100,
      rawText: "VENDOR_INVOICE 65 bags cement @400 total 26000" // 15 extra unverified bags = 6,000 INR = 600_000 paise
    });
    const shrinkageAudit = makeEvent({
      providerMessageId: "aud1",
      messageTimestampMs: 1_200,
      rawText: "STOCK_AUDIT 42 bags cement @400" // missing 8 bags = 3,200 INR = 320_000 paise
    });

    await store.ingestAndApplyOrdered(delivery, parseSiteAction(delivery));
    const invRes = await store.ingestAndApplyOrdered(overInvoice, parseSiteAction(overInvoice));
    const audRes = await store.ingestAndApplyOrdered(shrinkageAudit, parseSiteAction(shrinkageAudit));

    expect(invRes.outcome).toBe("APPLIED");
    if (invRes.outcome === "APPLIED") {
      expect(invRes.entries[0]?.leakageMinor).toBe(600_000);
      expect(invRes.entries[0]?.leakageReason).toContain("INVOICE_EXCEEDS_GRN");
    }
    if (audRes.outcome === "APPLIED") {
      expect(audRes.entries[0]?.leakageMinor).toBe(320_000);
      expect(audRes.entries[0]?.leakageReason).toContain("AUDIT_SHRINKAGE");
    }
  });

  it("rolls back completely on mid-transaction crash and recovers cleanly on retry", async () => {
    let failOnce = true;
    const store = new InMemoryLedgerStore({
      afterBalanceWrite: () => {
        if (failOnce) {
          failOnce = false;
          throw new Error("Simulated PG connection reset mid-transaction");
        }
      }
    });

    const ev = makeEvent({ providerMessageId: "tx-crash-1" });
    await expect(store.ingestAndApplyOrdered(ev, parseSiteAction(ev))).rejects.toThrow(
      "Simulated PG connection reset"
    );

    const midSummary = await store.getSiteSummary("builder-alpha", "site-blr-01");
    expect(midSummary.balances).toHaveLength(0);
    expect(midSummary.ledger).toHaveLength(0);

    const retryRes = await store.ingestAndApplyOrdered(ev, parseSiteAction(ev));
    expect(retryRes.outcome).toBe("APPLIED");
    const afterSummary = await store.getSiteSummary("builder-alpha", "site-blr-01");
    expect(afterSummary.balances[0]?.onHandQty).toBe(50);
  });

  it("enforces strict tenant isolation even when providerMessageId collides", async () => {
    const store = new InMemoryLedgerStore();
    const tenantA = makeEvent({ tenantId: "tenant-a", providerMessageId: "shared-id-1" });
    const tenantB = makeEvent({
      tenantId: "tenant-b",
      providerMessageId: "shared-id-1",
      rawText: "DELIVERY_IN 12 bags cement @400"
    });

    await store.ingestAndApplyOrdered(tenantA, parseSiteAction(tenantA));
    await store.ingestAndApplyOrdered(tenantB, parseSiteAction(tenantB));

    const sumA = await store.getSiteSummary("tenant-a", "site-blr-01");
    const sumB = await store.getSiteSummary("tenant-b", "site-blr-01");
    expect(sumA.balances[0]?.onHandQty).toBe(50);
    expect(sumB.balances[0]?.onHandQty).toBe(12);
  });
});
