-- IMPORTANT: Execute this file strictly AFTER sql/spqr_setup.sql (or sql/spqr_setup_2shards.sql)!
-- Managed SPQR checks that tenant_orders is already attached to distribution ds_tenants;
-- running schema.sql first fails with: `distribution for relation "tenant_orders" not found`.
--
-- Run through Managed SPQR router (dbname=appdb, user=appuser, target_session_attrs=read-write).
-- The primary key includes tenant_id so uniqueness is enforced locally per shard
-- and idempotent retries (ON CONFLICT DO NOTHING) work safely across failovers.

CREATE TABLE IF NOT EXISTS tenant_orders (
    tenant_id    INTEGER     NOT NULL,
    order_id     TEXT        NOT NULL,
    amount_cents INTEGER     NOT NULL CHECK (amount_cents > 0),
    payload      TEXT        NOT NULL DEFAULT '',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, order_id)
);

CREATE INDEX IF NOT EXISTS idx_tenant_orders_created
    ON tenant_orders (tenant_id, created_at DESC);
