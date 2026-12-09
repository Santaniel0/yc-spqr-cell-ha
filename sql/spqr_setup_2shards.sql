-- Two-shard (budget/quota) variant when Terraform is deployed with shard_count = 2.
-- Run via psql connected to SPQR admin console using the dedicated admin user (grants = ["admin"]):
--   PGPASSWORD="<spqr_admin_password>" psql \
--     "host=<SPQR_INFRA_FQDN> port=6432 sslmode=verify-full sslrootcert=~/.postgresql/root.crt dbname=spqr-console user=console_ops" \
--     -f /opt/spqr-cell/sql/spqr_setup_2shards.sql

CREATE DISTRIBUTION ds_tenants COLUMN TYPES integer;

ALTER DISTRIBUTION ds_tenants ATTACH RELATION tenant_orders DISTRIBUTION KEY tenant_id;

-- Create key ranges strictly from HIGHEST to LOWEST lower bound
CREATE KEY RANGE krid2 FROM 1001 ROUTE TO shard2 FOR DISTRIBUTION ds_tenants;
CREATE KEY RANGE krid1 FROM 1 ROUTE TO shard1 FOR DISTRIBUTION ds_tenants;

SHOW shards;
SHOW distributions;
SHOW key_ranges;
SHOW routers;
SHOW pools;
SHOW backend_connections;
