import { readFile } from "node:fs/promises";
import pg from "pg";
import { InMemoryLedgerStore } from "./db/in-memory-ledger.js";
import { PostgresLedgerStore } from "./db/postgres-ledger.js";
import {
  BullMqShardDispatcher,
  InProcessShardDispatcher,
  parseRedisConnectionOptions,
  SiteIngestionCoordinator
} from "./queue/bullmq-coordinator.js";
import { createAppServer } from "./server.js";

async function main(): Promise<void> {
  const port = Number(process.env.PORT ?? 3000);
  const storageMode = (process.env.STORAGE_MODE ?? "postgres").toLowerCase();
  const shardCount = Number(process.env.INGEST_SHARD_COUNT ?? 8);
  const reorderWindowMs = Number(process.env.REORDER_WINDOW_MS ?? 400);

  const config = {
    shardCount,
    reorderWindowMs,
    maxAttempts: 4,
    backoffDelayMs: 250
  };

  let closeInfra: () => Promise<void>;
  let store;
  let coordinator: SiteIngestionCoordinator;

  if (storageMode === "memory") {
    store = new InMemoryLedgerStore();
    const dispatcher = new InProcessShardDispatcher(config);
    coordinator = new SiteIngestionCoordinator(store, dispatcher, config);
    dispatcher.attachCoordinator(coordinator);
    closeInfra = async () => {
      await dispatcher.close();
    };
  } else {
    const databaseUrl =
      process.env.DATABASE_URL ?? "postgres://pyrock:pyrock@localhost:5432/pyrock_ingest";
    const redisUrl = process.env.REDIS_URL ?? "redis://localhost:6379";
    const pool = new pg.Pool({ connectionString: databaseUrl });
    const schemaSql = await readFile(new URL("./db/schema.sql", import.meta.url), "utf8");
    await pool.query(schemaSql);

    // Pass plain ConnectionOptions so BullMQ creates dedicated blocking connections per Worker.
    const redisConn = parseRedisConnectionOptions(redisUrl);
    store = new PostgresLedgerStore(pool);
    const dispatcher = new BullMqShardDispatcher(redisConn, config);
    coordinator = new SiteIngestionCoordinator(store, dispatcher, config);
    dispatcher.startWorkers(redisConn, coordinator);
    closeInfra = async () => {
      await dispatcher.close();
      await pool.end();
    };
  }

  const apiTokens = process.env.API_TOKENS_JSON
    ? (JSON.parse(process.env.API_TOKENS_JSON) as Record<string, string>)
    : undefined;
  const serverDeps = {
    store,
    coordinator,
    ...(process.env.WHATSAPP_WEBHOOK_SECRET
      ? { webhookSecret: process.env.WHATSAPP_WEBHOOK_SECRET }
      : {}),
    ...(apiTokens ? { apiTokens } : {})
  };
  const server = createAppServer(serverDeps);

  await new Promise<void>((resolve) => {
    server.listen(port, () => {
      console.log(
        `[whatsapp-site-ingest-guard] listening on :${port} (mode=${storageMode}, shards=${shardCount}, reorderWindowMs=${reorderWindowMs})`
      );
      resolve();
    });
  });

  const shutdown = async () => {
    server.close();
    await closeInfra();
    process.exit(0);
  };
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}

const isEntrypoint = process.argv[1]?.endsWith("index.js") || process.argv[1]?.endsWith("index.ts");
if (isEntrypoint) {
  main().catch((err) => {
    console.error("Fatal startup failure:", err);
    process.exit(1);
  });
}
