import { createHmac } from "node:crypto";
import type { AddressInfo } from "node:net";
import { describe, expect, it } from "vitest";
import { InMemoryLedgerStore } from "../src/db/in-memory-ledger.js";
import { PostgresLedgerStore, type SqlPoolLike } from "../src/db/postgres-ledger.js";
import { parseSiteAction } from "../src/domain/parser-and-leakage.js";
import {
  SiteIngestionCoordinator,
  type IngestJobPayload,
  type ShardDispatcher
} from "../src/queue/bullmq-coordinator.js";
import { createAppServer } from "../src/server.js";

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

describe("PostgresLedgerStore SQL transaction invariants & HTTP webhook gateway", () => {
  it("issues BEGIN -> advisory lock -> ON CONFLICT -> FOR UPDATE -> COMMIT and rolls back on failure", async () => {
    const sqlLog: string[] = [];
    let shouldFailInsert = false;

    const fakePool: SqlPoolLike = {
      async query() {
        return { rows: [], rowCount: 0 } as never;
      },
      async connect() {
        return {
          async query(text: string) {
            const sql = text.trim().split(/\s+/).slice(0, 4).join(" ");
            sqlLog.push(sql);
            if (text.includes("SELECT last_applied_ts_ms")) {
              return { rows: [], rowCount: 0 } as never;
            }
            if (text.includes("INSERT INTO inbound_messages")) {
              return { rows: [{ provider_message_id: "pg-1" }], rowCount: 1 } as never;
            }
            if (text.includes("SELECT unit, on_hand_qty")) {
              return { rows: [], rowCount: 0 } as never;
            }
            if (text.includes("INSERT INTO site_inventory_ledger") && shouldFailInsert) {
              throw new Error("serialization_failure 40001");
            }
            return { rows: [], rowCount: 1 } as never;
          },
          release() {
            sqlLog.push("RELEASE");
          }
        } as never;
      }
    };

    const pgStore = new PostgresLedgerStore(fakePool);
    const event = {
      tenantId: "t1",
      siteId: "s1",
      chatJid: "c@g.us",
      senderPhone: "911",
      providerMessageId: "pg-1",
      messageTimestampMs: 1_000,
      receivedAtMs: 1_010,
      source: "cloud_api" as const,
      kind: "text" as const,
      rawText: "DELIVERY_IN 10 bags cement @400"
    };

    const res = await pgStore.ingestAndApplyOrdered(event, parseSiteAction(event));
    expect(res.outcome).toBe("APPLIED");
    expect(sqlLog[0]).toBe("BEGIN");
    expect(sqlLog.some((s) => s.startsWith("SELECT pg_advisory_xact_lock"))).toBe(true);
    expect(sqlLog.some((s) => s.startsWith("SELECT unit, on_hand_qty"))).toBe(true);
    expect(sqlLog).toContain("COMMIT");
    expect(sqlLog.at(-1)).toBe("RELEASE");

    sqlLog.length = 0;
    shouldFailInsert = true;
    await expect(pgStore.ingestAndApplyOrdered(event, parseSiteAction(event))).rejects.toThrow(
      "serialization_failure"
    );
    expect(sqlLog).toContain("ROLLBACK");
    expect(sqlLog).not.toContain("COMMIT");
    expect(sqlLog.at(-1)).toBe("RELEASE");
  });

  it("verifies HMAC-SHA256 webhook signatures, normalizes Cloud API events, and serves site summaries", async () => {
    const store = new InMemoryLedgerStore();
    const dispatcher = new ImmediateTestDispatcher();
    const coordinator = new SiteIngestionCoordinator(store, dispatcher, {
      shardCount: 4,
      reorderWindowMs: 0,
      maxAttempts: 3,
      backoffDelayMs: 50
    });
    dispatcher.coordinator = coordinator;

    const secret = "pyrock-webhook-test-secret";
    const server = createAppServer({ store, coordinator, webhookSecret: secret });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address() as AddressInfo;
    const baseUrl = `http://127.0.0.1:${addr.port}`;

    try {
      const cloudBody = JSON.stringify({
        entry: [
          {
            changes: [
              {
                value: {
                  metadata: { phone_number_id: "pn-99" },
                  messages: [
                    {
                      id: "wamid.cloud.1",
                      from: "919876543210",
                      timestamp: "1766200000",
                      type: "text",
                      text: { body: "DELIVERY_IN 40 bags cement @400" }
                    }
                  ]
                }
              }
            ]
          }
        ]
      });

      const badSigRes = await fetch(`${baseUrl}/webhooks/whatsapp?tenantId=t-http&siteId=site-a`, {
        method: "POST",
        headers: { "content-type": "application/json", "x-hub-signature-256": "sha256=deadbeef" },
        body: cloudBody
      });
      expect(badSigRes.status).toBe(401);

      const sig = `sha256=${createHmac("sha256", secret).update(cloudBody).digest("hex")}`;
      const okRes = await fetch(`${baseUrl}/webhooks/whatsapp?tenantId=t-http&siteId=site-a`, {
        method: "POST",
        headers: { "content-type": "application/json", "x-hub-signature-256": sig },
        body: cloudBody
      });
      expect(okRes.status).toBe(202);

      const summaryRes = await fetch(`${baseUrl}/sites/t-http/site-a/summary`);
      expect(summaryRes.status).toBe(200);
      const summaryJson = (await summaryRes.json()) as {
        balances: Array<{ onHandQty: number }>;
        ledger: Array<{ providerMessageId: string }>;
      };
      expect(summaryJson.balances[0]?.onHandQty).toBe(40);
      expect(summaryJson.ledger[0]?.providerMessageId).toBe("wamid.cloud.1");
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });
});
