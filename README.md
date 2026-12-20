# whatsapp-site-ingest-guard

Production-focused **TypeScript + BullMQ + Redis + PostgreSQL** proof-of-work architecture for reliable **WhatsApp (Baileys & Cloud API)** construction-site ingestion, ordered burst processing, fenced session persistence, and deterministic revenue-leakage detection.

## Architecture & Guarantees

```text
WhatsApp Cloud Webhook / Baileys Socket (with fencingEpoch)
        │
        ▼ (HMAC-SHA256 + Zod validation)
POST /webhooks/whatsapp ──► FNV-1a Hash Shard Router (tenantId:siteId)
                                │
                                ▼
             BullMQ Shard Queues (site-ingest-shard-0..N, concurrency: 1)
             jobId = ingest_<tenantId>_<providerMessageId> (no ':' chars)
                                │
                                ▼
          PostgreSQL Transaction (BEGIN + pg_advisory_xact_lock + FOR UPDATE)
           ├── 1. Reject stale Baileys epochs (FencingViolationError -> DLQ)
           ├── 2. Deduplicate (PK tenant_id, provider_message_id ON CONFLICT DO NOTHING)
           ├── 3. Causal Reorder Buffer (hold window -> drain ORDER BY message_ts_ms ASC)
           ├── 4. Atomic Balance Update + Revenue Leakage Check
           └── 5. SAVEPOINT-isolated DLQ on poison messages + next-wakeup flush scheduling
```

### Failure Modes Addressed

| Failure Mode | Mechanism |
| :--- | :--- |
| **Duplicate Baileys/Cloud webhooks** | Deterministic sanitized BullMQ `jobId` + PostgreSQL `(tenant_id, provider_message_id)` primary key `ON CONFLICT DO NOTHING` |
| **Out-of-order burst arrivals** (`ISSUE_OUT` arrives before `DELIVERY_IN`) | Configurable `REORDER_WINDOW_MS` causal buffer drained in strict `(message_ts_ms ASC, provider_message_id ASC)` order via self-rescheduling BullMQ delayed flush jobs |
| **Concurrent site bursts / lost stock updates** | Consistent FNV-1a per-site shard queues (`concurrency: 1` in OSS BullMQ, no Pro dependency) + PostgreSQL `pg_advisory_xact_lock` + `SELECT ... FOR UPDATE` |
| **Split-brain Baileys pods corrupting Signal keys** | `wa_sessions` lease table with monotonic `fencing_epoch` CAS updates; stale workers throw `FencingViolationError` and step down cleanly |
| **Poison payload inside burst** (e.g. unit mismatch `tons` vs `bags`) | Per-item SQL `SAVEPOINT` isolates poison events into `dead_letter_events` + `UnrecoverableError` without blocking valid events behind it |
| **Transient DB/network crash mid-transaction** | Full `ROLLBACK` on transaction failure + BullMQ exponential backoff retries + DLQ (`TRANSIENT_EXHAUSTED`) with `POST /dlq/:id/replay` |
| **Cross-tenant IDOR / unauthenticated DLQ access** | Tenant-scoped `API_TOKENS_JSON` Bearer enforcement via `timingSafeEqual` + fails closed on cross-tenant reads & DLQ replays (`401`/`403`) |
| **SSRF / watermark poisoning / split-brain spoofing** | Strict `https://` public-host-only `attachmentUrl`, 60s max future clock skew, strict hex `sha256` HMAC check, exact `fencingEpoch === active`, prototype-safe Cloud routing |

## Leakage Invariants Checked

- **`INVOICE_EXCEEDS_GRN`**: Vendor billed quantity exceeds cumulative `verified_received_qty` at that site.
- **`PHANTOM_ZERO_QTY_INVOICE`**: Vendor billed positive money against zero delivered quantity.
- **`NEGATIVE_STOCK_ISSUE`**: Material issued out exceeds current `on_hand_qty` (using fixed 6-decimal `roundQty` precision to avoid IEEE-754 false alerts).
- **`AUDIT_SHRINKAGE`**: Physical `STOCK_AUDIT` count falls below ledger `on_hand_qty`.

## Quick Start

```bash
# 1. Start PostgreSQL 16 + Redis 7 (mapped to host ports 55432 & 56379 to avoid local 5432/6379 conflicts)
docker compose up -d postgres redis --wait

# 2. Configure environment (defaults match 55432 & 56379)
cp .env.example .env

# 3. Install, typecheck, build, test, and run live E2E demo
npm install
npm run typecheck
npm run build
npm test
npm run demo

# Or run the standalone HTTP server without Docker:
# STORAGE_MODE=memory npm start
# Or run full Postgres + Redis stack:
# npm run dev
```

## Endpoints

- `GET /healthz` — liveness check
- `POST /webhooks/whatsapp` — ingest Cloud API webhooks (with optional `X-Hub-Signature-256`) or direct normalized events
- `GET /sites/:tenantId/:siteId/summary` — site material balances, audit ledger, and leakage flags
- `GET /dlq` & `POST /dlq/:id/replay` — inspect and replay dead-lettered events
