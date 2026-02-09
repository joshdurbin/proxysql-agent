# proxysql-agent

`proxysql-agent` is a Go service that continuously reconciles ProxySQL configuration from live control-plane inputs.

It replaces template-rendered static config workflows with active reconciliation loops driven by:

- Consul service catalog events (backend topology and capacity)
- Consul KV events (query rule policies)
- MySQL user source-of-truth reads (`mysql.user`)

## Run Modes

- `agent`: full reconciliation engine (watchers, reconcilers, health, metrics)
- `stats`: health/metrics-oriented runtime mode without mutation loops

Additional utility commands:

- `validate-config`
- `dry-run`
- `sample-config` (writes a sample YAML config to disk)

## Architecture

```mermaid
flowchart LR
  CLI["CLI (cobra/viper)"] --> MODES["Run Modes"]
  MODES --> AGENT["agent mode"]
  MODES --> STATS["stats mode"]

  AGENT --> CFG["internal/config"]
  AGENT --> WATCH["internal/consul watcher"]
  AGENT --> HEALTH["HTTP server (/healthz, /readyz, /status, /metrics)"]
  AGENT --> METRICS["internal/metrics"]

  WATCH -->|"service events"| SRVREC["server reconciler"]
  WATCH -->|"service events"| USERREC["user reconciler"]
  WATCH -->|"kv events"| QREC["query-rule reconciler"]

  SRVREC --> PLAN["reconcile plan builders"]
  USERREC --> PLAN
  QREC --> PLAN

  PLAN --> PROMO["promotion manager"]
  PROMO --> SQLC["sqlc repositories"]
  PROMO --> RAWCMD["LOAD/SAVE ... TO RUNTIME/DISK"]

  SQLC --> PROXY["ProxySQL admin DB"]
  RAWCMD --> PROXY

  SRVREC --> SSTATE["in-memory server disappearance TTL state"]

  WATCH --> MAINT["maintenance + health-check classification"]
  MAINT --> SRVREC

  STATS --> HEALTH
  STATS --> METRICS
```

## Reconciliation Behavior

### Servers and Hostgroups

- Builds desired `mysql_servers`, `mysql_replication_hostgroups`, and `mysql_hostgroup_attributes` from Consul service data plus static hostgroup policy.
- Relies on ProxySQL replication hostgroup monitoring (`check_type`) to classify backends as writer/reader at runtime.
- Supports per-pool role rebalance policy (`writer_weight`, `reader_weight`, `writer_max_replication_lag`, `reader_max_replication_lag`) to correct post-failover runtime weight/lag drift.
- If a server disappears from Consul, it is kept as `OFFLINE_SOFT` for `server_sync.disappearance_ttl` before deletion.
- If a node/service is in Consul maintenance, target server rows are set to `OFFLINE_SOFT`.

### Users

- Reads users from MySQL 8.0 system tables (`mysql.user`).
- Applies static hostgroup/max-connections mapping policy.
- Immediately removes ProxySQL users that are no longer present in MySQL source-of-truth.

### Query Rules

- Parses KV policy payloads under `query_cache_prefix`.
- Preferred KV layout is cluster-scoped: `<query_cache_prefix>/<cluster_name>/<rule_name>`.
- Generates deterministic managed `rule_id` values.
- Reconciles only agent-managed query rules (using managed comment prefix).

### Drift Correction

- A periodic full reconcile tick (`sync_intervals.full_reconcile`) re-applies all agent-managed state:
  - `mysql_servers`, `mysql_replication_hostgroups`, `mysql_hostgroup_attributes`
  - `mysql_users`
  - `mysql_query_rules`
- This repairs manual/operator edits made directly in ProxySQL runtime/memory tables.

## Health and Metrics

Health endpoints:

- `GET /healthz`
- `GET /readyz`
- `GET /status`

Metrics endpoint:

- `GET /metrics` (Prometheus format)

Telemetry includes:

- known object count gauges (`db_nodes`, `query_rules_desired`, `users_source`, `peers_active`, etc.)
- reconcile and SQL operation latency histograms
- health/readiness/sql-connected status gauges
- process and Go runtime stats via default Prometheus collectors

Health includes:

- SQL connectivity state
- config freshness vs `health.config_staleness_threshold`
- query probe results
- optional local Consul maintenance enforcement via `health.fail_on_local_consul_maintenance`

## Config Highlights

See sample config at:

- `configs/example-agent.yaml`

Key sections:

- `consul`
- `mysql_source`
- `hostgroup_proliferation`
- `user_sync`
- `server_sync`
- `promote`
- `health`

For health query probes:
- `health.probe_targets.read_write_dsn` and `health.probe_targets.read_only_dsn` can be set to run probes against read-write/read-only data paths.
- If probe target DSNs are not set, probes fall back to the ProxySQL admin SQL client.

`consul.topology_kv_prefix` is watched at `<prefix>/<cluster_name>` to trigger server reconcile on orchestrator topology changes.

Upstream DB Consul service metadata contract (required):

- `cluster`
- `weight`
- `max_connections`
- `max_replication_lag` (mapped to `mysql_servers.max_replication_lag`)
- `max_writers_in_group` (mapped to writer `mysql_hostgroup_attributes.max_num_online_servers`)

ProxySQL 2.7.x compatibility note:
- `mysql_replication_hostgroups` does not expose a `max_writers` column in this runtime.
- writer fan-in control is enforced through writer hostgroup attributes (`max_num_online_servers`) derived from `max_writers_in_group`.

`mysql_source` supports either:
- `username` + `password` (+ optional `database`, default `mysql`)
- or `dsn_template` for advanced DSN control

`dry_run: true` enables no-op rollout mode:
- reconciler plans are logged
- no writes are made to ProxySQL admin tables/runtime

## Quick Start

Build:

```bash
go build -o /tmp/proxysql-agent ./cmd/proxysql-agent
```

Validate config:

```bash
/tmp/proxysql-agent validate-config --mode agent --config configs/example-agent.yaml
```

Generate a sample config file:

```bash
/tmp/proxysql-agent sample-config --mode agent --output /tmp/proxysql-agent.sample.yaml --overwrite
```

Run agent:

```bash
/tmp/proxysql-agent agent --config configs/example-agent.yaml
```

## Integration Scaffold

Integration assets are provided under:

- `test/integration/`
- `scripts/integration/run-scenarios.sh`

Start stack:

```bash
docker compose -f test/integration/docker-compose.yml up -d
```

Run full assertion-based integration verification:

```bash
make integration-verify
```

The suite exits non-zero on any failed contract check (failover rebalance, consul maintenance handling, peer-aware connection limits, query rules, and user sync).

## Operational Docs

- `docs/operations/proxysql-agent-migration-runbook.md`
- `docs/operations/proxysql-agent-canary-checklist.md`
