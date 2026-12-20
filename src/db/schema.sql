-- PostgreSQL schema for whatsapp-site-ingest-guard
-- Enforces linearizable per-site stock updates, webhook/Baileys idempotency,
-- causal out-of-order buffering, fenced session leases, and durable DLQ replay.

CREATE TABLE IF NOT EXISTS wa_sessions (
  tenant_id TEXT NOT NULL,
  session_id TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('DISCONNECTED', 'CONNECTING', 'QR_REQUIRED', 'CONNECTED', 'DEGRADED_RECONNECTING')),
  creds_json JSONB NOT NULL DEFAULT '{}'::jsonb,
  keys_json JSONB NOT NULL DEFAULT '{}'::jsonb,
  fencing_epoch BIGINT NOT NULL DEFAULT 1,
  lease_owner TEXT,
  lease_expires_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (tenant_id, session_id)
);

CREATE TABLE IF NOT EXISTS site_ordering_watermarks (
  tenant_id TEXT NOT NULL,
  site_id TEXT NOT NULL,
  last_applied_ts_ms BIGINT NOT NULL DEFAULT 0,
  last_applied_msg_id TEXT NOT NULL DEFAULT '',
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (tenant_id, site_id)
);

CREATE TABLE IF NOT EXISTS inbound_messages (
  tenant_id TEXT NOT NULL,
  provider_message_id TEXT NOT NULL,
  site_id TEXT NOT NULL,
  chat_jid TEXT NOT NULL,
  sender_phone TEXT NOT NULL,
  source TEXT NOT NULL CHECK (source IN ('baileys', 'cloud_api')),
  kind TEXT NOT NULL CHECK (kind IN ('text', 'voice_note', 'image_receipt')),
  raw_text TEXT NOT NULL,
  message_ts_ms BIGINT NOT NULL,
  received_at_ms BIGINT NOT NULL,
  payload_json JSONB NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('RECEIVED', 'BUFFERED_OOO', 'APPLIED', 'DEAD_LETTER')),
  applied_at TIMESTAMPTZ,
  PRIMARY KEY (tenant_id, provider_message_id)
);

CREATE INDEX IF NOT EXISTS idx_inbound_site_buffered
  ON inbound_messages (tenant_id, site_id, status, message_ts_ms, provider_message_id);

CREATE TABLE IF NOT EXISTS site_material_balances (
  tenant_id TEXT NOT NULL,
  site_id TEXT NOT NULL,
  material_code TEXT NOT NULL,
  unit TEXT NOT NULL,
  on_hand_qty DOUBLE PRECISION NOT NULL DEFAULT 0,
  verified_received_qty DOUBLE PRECISION NOT NULL DEFAULT 0,
  claimed_billed_qty DOUBLE PRECISION NOT NULL DEFAULT 0,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (tenant_id, site_id, material_code)
);

CREATE TABLE IF NOT EXISTS site_inventory_ledger (
  entry_id TEXT NOT NULL,
  tenant_id TEXT NOT NULL,
  site_id TEXT NOT NULL,
  material_code TEXT NOT NULL,
  provider_message_id TEXT NOT NULL,
  event_type TEXT NOT NULL CHECK (event_type IN ('DELIVERY_IN', 'ISSUE_OUT', 'VENDOR_INVOICE', 'STOCK_AUDIT')),
  delta_qty DOUBLE PRECISION NOT NULL,
  balance_after DOUBLE PRECISION NOT NULL,
  invoiced_amount_minor BIGINT NOT NULL DEFAULT 0,
  expected_amount_minor BIGINT NOT NULL DEFAULT 0,
  leakage_minor BIGINT NOT NULL DEFAULT 0,
  leakage_reason TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (entry_id),
  UNIQUE (tenant_id, provider_message_id)
);

CREATE TABLE IF NOT EXISTS dead_letter_events (
  dlq_id TEXT NOT NULL,
  tenant_id TEXT NOT NULL,
  site_id TEXT NOT NULL,
  provider_message_id TEXT NOT NULL,
  classification TEXT NOT NULL CHECK (classification IN ('POISON_SCHEMA', 'TRANSIENT_EXHAUSTED', 'FENCING_VIOLATION')),
  attempts INT NOT NULL,
  error_message TEXT NOT NULL,
  payload_json JSONB NOT NULL,
  replayed_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (dlq_id),
  UNIQUE (tenant_id, provider_message_id)
);
