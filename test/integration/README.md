# Integration Environment

This directory contains an end-to-end integration scaffold for `proxysql-agent`:

- Consul
- MySQL 8.0.40 writer + two replicas (GTID replication)
- ProxySQL admin/query ports
- proxysql-agent running in `agent` mode (inside Docker network)
- Replication bootstrap helper (`mysql-replication-bootstrap`)

## Start Environment

```bash
docker compose -f test/integration/docker-compose.yml up -d
```

## Stop Environment

```bash
docker compose -f test/integration/docker-compose.yml down -v
```

## Scenario Suite

Run the assertion-based suite:

```bash
./scripts/integration/run-scenarios.sh
```

The suite is hard-fail (non-zero exit) and validates:

1. Replication health for both replicas.
2. Consul upstream DB service registration and initial ProxySQL seeding.
3. Peer-aware connection limit redistribution (`peers_active` change).
4. DB maintenance mode propagation to `OFFLINE_SOFT` in `mysql_servers`.
5. Failover + writer/reader role rebalance (weights and max replication lag).
6. Query rule reconciliation from KV.
7. Query rule safety behavior when KV payloads are malformed (no destructive wipe).
8. Immediate user add/remove sync from MySQL source.
9. Health failure/recovery when local Consul maintenance is enabled/disabled.

## Integration Config

Integration mode uses:

- `test/integration/proxysql-agent.yaml`

This config points the agent to in-network service names (`consul`, `proxysql`, MySQL nodes) and uses short reconcile intervals for deterministic checks.
