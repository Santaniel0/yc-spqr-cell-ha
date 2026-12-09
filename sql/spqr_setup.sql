-- Run via psql connected to SPQR admin console using the dedicated admin user (grants = ["admin"]):
--   PGPASSWORD="<spqr_admin_password>" psql \
--     "host=<SPQR_INFRA_FQDN> port=6432 sslmode=verify-full sslrootcert=~/.postgresql/root.crt dbname=spqr-console user=console_ops" \
--     -f /opt/spqr-cell/sql/spqr_setup.sql
--
-- 1. Create ranged distribution on integer tenant_id
CREATE DISTRIBUTION ds_tenants COLUMN TYPES integer;

-- 2. Attach application table and declare sharding key
ALTER DISTRIBUTION ds_tenants ATTACH RELATION tenant_orders DISTRIBUTION KEY tenant_id;

-- 3. Create key ranges strictly from HIGHEST to LOWEST lower bound!
--    In SPQR QDB, creating lower ranges first causes:
--    "key range krid2 intersects with key range krid1 in QDB"
--    because each range extends to +infinity until a higher range splits it.
CREATE KEY RANGE krid3 FROM 2001 ROUTE TO shard3 FOR DISTRIBUTION ds_tenants;
CREATE KEY RANGE krid2 FROM 1001 ROUTE TO shard2 FOR DISTRIBUTION ds_tenants;
CREATE KEY RANGE krid1 FROM 1 ROUTE TO shard1 FOR DISTRIBUTION ds_tenants;

-- 4. Verify control-plane topology and pools in spqr-console
SHOW shards;
SHOW distributions;
SHOW key_ranges;
SHOW routers;
SHOW pools;
SHOW backend_connections;
