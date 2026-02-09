# ProxySQL Agent Migration Runbook

Date: 2026-02-07

## Objective

Migrate from `consul-template` rendered ProxySQL config to continuous `proxysql-agent` reconciliation with safe canary rollout and rollback.

## Scope

- One ProxySQL cluster per DB cluster (`1:1` mapping).
- MySQL only.
- Existing startup currently includes `--initial`.

## Preconditions

1. `proxysql-agent` binary deployed on target hosts.
2. Consul service metadata keys are present for upstream DB service instances:
- `cluster`
- `weight`
- `max_connections`
- `max_replication_lag`
- optional: `check_type`, `max_writers_in_group`, `maintenance_mode`, `use_ssl`
3. Consul KV path `<consul.topology_kv_prefix>/<cluster_name>` is available for orchestrator topology signals.
4. MySQL source user exists with permissions to read `mysql.user`.
5. ProxySQL admin credentials available for agent writes.
6. Monitoring is set for:
- `/healthz`
- `/readyz`
- `/metrics`

## Deployment Phases

### Phase A: Shadow Validation (No Routing Ownership Change)

1. Deploy `proxysql-agent` with:
- `promote.save_to_disk=false`
- existing ProxySQL startup unchanged
- health endpoint exposed
2. Keep `consul-template` active.
3. Verify:
- no agent crashes
- service/KV watch events observed
- no uncontrolled reconcile loops
- no unexpected user/rule churn in ProxySQL tables

Exit criteria:
- 24h stable on non-critical cluster.

### Phase B: Canary Ownership

1. Pick one low-risk cluster.
2. Disable `consul-template` updates for that canary cluster.
3. Keep static generated config file as rollback artifact.
4. Run `proxysql-agent` as active owner.
5. Validate canary scenarios:
- DB topology change (writer flip)
- metadata updates (`weight`, `max_connections`)
- MySQL user add/remove with immediate reflection behavior
- query rule KV update
- temporary Consul outage

Exit criteria:
- no routing regressions
- reconcile freshness within SLO
- no critical alerts for 48h.

### Phase C: Progressive Rollout

1. Roll out by environment tier:
- staging
- one production slice
- remaining production clusters
2. Rollout gate for each wave:
- all health checks green
- no sustained stale config
- no increase in DB/proxy error rates

## Rollback Procedure

If canary/wave fails:

1. Stop `proxysql-agent` service on affected nodes.
2. Re-enable `consul-template` updates.
3. Reload ProxySQL from known-good config:
- restore config file if needed
- run ProxySQL reload command sequence used by current operations
4. Verify client traffic and hostgroup/user/rule state.
5. Capture incident notes and block next rollout wave.

## `--initial` Removal Plan

Current state:
- ProxySQL starts with `--initial` which wipes in-memory DB state.

Target state:
- remove `--initial` after durability validation so ProxySQL persists local state across restarts.

Steps:

1. During canary, keep `--initial` enabled while agent correctness is validated.
2. After canary stability, run restart test on canary without `--initial`.
3. Verify post-restart invariants:
- agent reconnects and reconciles
- expected hostgroups/users/query rules remain correct
- no prolonged stale health state
4. Roll this startup change cluster-by-cluster with rollback ready.

## Success Metrics

1. Reconcile success ratio > 99.9%.
2. Config freshness age below threshold across clusters.
3. No sustained increase in:
- client error rates
- DB connection saturation
- ProxySQL backend OFFLINE incidents.

## Post-Migration Cleanup

1. Remove `consul-template` service/config artifacts.
2. Remove legacy ProxySQL scheduler scripts no longer needed.
3. Update operational docs to agent-owned workflow only.
