-- Experiment 5: SPQR routing hints, default_route_behavior=BLOCK protection,
-- and multishard scatter-gather failure while shard1 is degraded/blackholed.
--
-- Run via SPQR router (dbname=appdb, user=appuser, target_session_attrs=read-write).

-- 1. Enable SPQR notice messages in this session to inspect shard routing
SET __spqr__reply_notice TO true;

-- 2. Healthy single-shard query (cell-2 -> shard2) succeeds even if shard1 is down
SELECT count(*) AS cell2_orders
FROM tenant_orders
WHERE tenant_id = 1050;

-- 3. Unattached table DDL/query under default_route_behavior = BLOCK:
--    Managed SPQR 3.2.0 rejects relations without a distribution immediately
--    ("ERROR: distribution for relation \"unattached_test\" not found").
CREATE TABLE IF NOT EXISTS unattached_test (id int);

-- 4. Unsharded query on an attached table without WHERE tenant_id = ...:
--    On Managed SPQR 3.2.0 this fans out across all shards (returning one row per shard
--    when healthy) and fails completely if shard1 is stopped.
SELECT count(*) AS unsharded_count
FROM tenant_orders;

-- 5. Multishard scatter-gather query forced via a routing hint.
--    While all shards are healthy, SPQR concatenates results and returns ONE count(*)
--    row per shard (not a single summed row; the application sums rows client-side).
--    When shard1 is stopped or blackholed, the ENTIRE query fails even though
--    shard2 and shard3 are healthy.
SELECT /* __spqr__scatter_query: true */ count(*) AS scatter_total
FROM tenant_orders;

-- 6. Targeted administrative inspection on a healthy shard using __spqr__execute_on
SELECT /* __spqr__execute_on: shard2 */ count(*) AS shard2_direct_count
FROM tenant_orders;
