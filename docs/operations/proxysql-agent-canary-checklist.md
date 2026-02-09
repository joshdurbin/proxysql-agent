# ProxySQL Agent Canary Checklist

Use this checklist per canary cluster.

## Pre-Canary

- [ ] `proxysql-agent` config validated with `validate-config`.
- [ ] Consul service metadata present and consistent.
- [ ] MySQL source credentials verified.
- [ ] ProxySQL admin connectivity verified.
- [ ] Alerting for health/metrics active.

## During Canary

- [ ] Agent process stable for at least 24h.
- [ ] `/healthz` and `/readyz` remain healthy.
- [ ] Reconcile freshness remains below threshold.
- [ ] `mysql_servers` reflects metadata updates.
- [ ] `mysql_users` mirrors MySQL source with immediate add/update/delete behavior.
- [ ] `mysql_query_rules` updates from Consul KV are reflected.
- [ ] Topology writer/reader transitions reconcile correctly.
- [ ] Consul outage degrades health as expected without crash.

## Restart/Durability

- [ ] Restart test with current startup flags passes.
- [ ] Restart test without `--initial` passes (post-approval stage).

## Exit Criteria

- [ ] No routing regressions.
- [ ] No unresolved Sev1/Sev2 incidents.
- [ ] Rollback drill verified.
- [ ] Approved to proceed to next rollout wave.
