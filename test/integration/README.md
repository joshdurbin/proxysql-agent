# Integration Environment

This directory contains an end-to-end integration scaffold for `proxysql-agent`:

- Consul
- MySQL 8.0.40 writer + two replicas (GTID replication)
- ProxySQL admin/query ports
- Replication bootstrap helper (`mysql-replication-bootstrap`)

## Start Environment

```bash
docker compose -f test/integration/docker-compose.yml up -d
```

## Stop Environment

```bash
docker compose -f test/integration/docker-compose.yml down -v
```

## Scenario Checklist

Run scenarios via `scripts/integration/run-scenarios.sh` after starting the stack.

1. Topology flip:
- Toggle `super_read_only` across writer/replicas and verify hostgroup reconciliation.

2. Replication sanity:
- Verify both replicas report `Replica_IO_Running=Yes` and `Replica_SQL_Running=Yes`.

3. Consul metadata update:
- Modify `weight`/`max_connections` metadata and verify `mysql_servers` changes.

4. User churn:
- Add/remove MySQL users on writer and validate ProxySQL `mysql_users` sync with retention.

5. Query rule KV update:
- Write rule payload under `proxysql/query-rules/by-db-cluster` and verify ProxySQL `mysql_query_rules`.

6. Consul outage:
- Stop Consul and verify the agent remains running in degraded mode with health signaling stale config.

## Agent Example Command

```bash
./proxysql-agent agent --config configs/example-agent.yaml
```

The integration-specific DSNs, Consul endpoint/token, and reconcile policy are expected in `configs/example-agent.yaml` (or via `PROXYSQL_AGENT_*` env vars).
