# proxysql-agent Consolidated Requirements

Date: 2026-02-09  
Status: Agreed baseline (distilled from requirement + implementation conversations)

## 1. Purpose and Scope

Build `proxysql-agent` as a Go service that runs beside ProxySQL and continuously reconciles ProxySQL configuration from external control-plane state.

Primary goal:
- Replace rendered static file workflows (`consul-template` + manual/scripted reload paths) with an active, resilient agent.

In scope for first pass:
- MySQL backends only.
- ProxySQL admin interface (MySQL protocol) automation.
- Consul service and KV watching.
- User synchronization from MySQL to ProxySQL.
- Query rule/cache reconciliation.
- Health and stats surfaces for operations and LBs.

Out of scope for first pass:
- PostgreSQL backend routing.
- One ProxySQL cluster routing to multiple DB clusters.

## 2. Non-Negotiable Technical Constraints

- Language: Go.
- Use open source libraries for major functionality when strong, well-tested options exist.
- Do not use Go libraries with module names starting with `bc-`.
- Logging must use `zerolog`.
- CLI and config parsing must use `cobra` + `viper`.
- SQL table operations must use `sqlc` where possible.
- Keep custom raw SQL limited to ProxySQL admin commands not representable via `sqlc`.
- Use interface boundaries and dependency injection for major components; include `samber/do` in the DI setup.

## 3. Topology and Cluster Model

- One ProxySQL cluster maps 1:1 with one DB cluster.
- The agent receives an upstream DB service name (for example `db-store-1`), and watches only that cluster's nodes.
- DB topology is primary/replica (single writer, multiple readers/followers).
- ProxySQL native replication hostgroup behavior determines writer/reader placement based on ProxySQL monitoring.
- Agent-side direct `super_read_only` probing is not required and should not be used for role decisions.

## 4. Required Run Modes and Commands

Required run modes:
- `agent`
- `stats`

Supported utility commands:
- `validate-config`
- `sample-config` (writes an example config to disk)
- `dry-run` helpers as needed

CLI philosophy:
- Configuration should come primarily from config file.
- Runtime flags should be minimal; target is mode selection plus `--config` path (and only essential operational overrides).

## 5. Configuration Requirements

Configuration file is the primary contract and must include at least:
- cluster identity (`cluster_name`).
- upstream DB Consul service to watch.
- Consul connectivity and ACL token configuration.
- ProxySQL admin connectivity and resilience settings.
- MySQL source connectivity settings for user synchronization, including configurable username/password.
- hostgroup proliferation policy (static agent policy).
- front-end limits and regex/default user connection policy.
- reconciliation intervals and jitter.
- server disappearance grace period.
- no-op mode toggle.
- health endpoint policy toggles.
- telemetry/export configuration.

## 6. Consul Requirements

### 6.1 Watches
The agent must watch:
- Upstream DB service entries (for backend membership + metadata changes).
- Topology KV path (`mysql/source/<cluster_name>` or configured prefix) to react quickly to failovers managed by orchestrator.
- `proxysql-agent` peer service entries (for active peer count and maintenance-aware capacity sharing).
- Local Consul node/service maintenance state when health policy enables that gate.

Use both:
- Event-driven watches (blocking query subscriptions).
- Periodic polling reconciliation as a safety net.

### 6.2 Service registration
The agent must register its own Consul service:
- Service name: `proxysql-agent` (or configured equivalent).
- Include cluster metadata (`cluster=<cluster_name>`).
- Include Prometheus discovery tags:
  - `prometheus:true`
  - `prometheus-port:<scrape_port>`
  - `prometheus-path:<scrape_path>`

### 6.3 Upstream DB metadata contract
Expected DB service metadata includes:
- weight
- max_connections
- max_replication_lag
- max_writers_in_group (or equivalent cluster policy source)
- optional maintenance/in-service signals

`max_replication_lag` from Consul metadata must be applied into ProxySQL `mysql_servers`.
`max_writers_in_group` must be enforced via writer hostgroup capacity controls compatible with ProxySQL 2.7.x (writer `mysql_hostgroup_attributes.max_num_online_servers`).

## 7. ProxySQL Ownership and Write Scope

When write mode is enabled (not no-op), the agent is responsible for reconciling:
- `mysql_servers`
- `mysql_replication_hostgroups`
- `mysql_hostgroup_attributes`
- `mysql_users`
- `mysql_query_rules`

Additional behavior:
- Read `runtime_*` tables for verification/drift detection.
- Promote changed modules to runtime using ProxySQL admin `LOAD ... TO RUNTIME` commands.
- Save to disk based on configured policy.
- Do not write these tables in no-op mode; log intended changes instead.

## 8. Reconciliation Requirements

The agent must run a full reconciliation loop at a configurable interval, and also reconcile on watch-triggered events.

Reconciliation must:
- Cover all ProxySQL configuration owned by the agent.
- Be idempotent.
- Correct manual/operator drift in memory/runtime tables back to desired state.
- Be serialized with in-process locking to prevent overlapping apply/promotion cycles.

### 8.1 Server lifecycle behavior
- If an upstream DB service/host disappears, keep it for configurable grace period, then remove from ProxySQL tables.
- If a DB service/host is in Consul maintenance, place it in `OFFLINE_SOFT` (or equivalent non-disruptive drain state).

### 8.2 Failover weight/lag rebalance parity
The agent must reproduce the legacy weight rebalance behavior currently handled by external scripts:
- After role changes/failovers, enforce configured writer/reader weights.
- Re-apply configured replication lag thresholds by role.
- Ensure active writer and replicas in each hostgroup pair have policy-correct values.

This rebalance should run:
- On topology KV watch events.
- On periodic reconciliation sweeps (low-frequency guardrail).

## 9. Hostgroup Proliferation and LB Semantics

- Multiple hostgroup pools are required for segmentation/use-case isolation.
- Proliferation strategy is static config in proxysql-agent (not inferred ad hoc).
- Writer/read-write hostgroups follow odd numbering; reader hostgroups follow even numbering.
- Two LB frontend interfaces are expected:
  - odd interface path serves read-write
  - even interface path serves read-only

## 10. User Synchronization Requirements

- MySQL is source of truth for users.
- Source schema: default MySQL 8.0.40 user tables.
- User sync should prioritize authoritative primary state where applicable.
- User create/update/delete must be reflected in ProxySQL immediately on sync (no retention cache).
- Agent-local SQLite state for user retention is not part of design and must not be used.

## 11. Peer-Aware Backend Connection Limits

The agent must adjust backend `max_connections` allocation based on active `proxysql-agent` peer count discovered in Consul:
- Capacity is shared dynamically across in-service peers.
- If peers enter maintenance/go out of service, remaining peers increase per-node limits proportionally.
- Works for arbitrary cluster size (not hardcoded to three).

## 12. Health, Telemetry, and Stats Requirements

### 12.1 Health endpoints
Health must support:
- config freshness/up-to-date checks.
- optional query probe checks (query checker behavior).
- optional failure when local Consul node/service is in maintenance mode.

This maintenance gate must be configurable.

### 12.2 Metrics and telemetry
Nearly all components must be metered, including:
- known counts: DB servers, query rules, users, peers, hostgroup pools.
- reconciliation cycle outcomes and drift correction counts.
- per-operation latency across Consul reads/watches, MySQL source reads, ProxySQL reads/writes/promotions, and health probes.
- component health and degraded state indicators.
- process/runtime stats for `stats` mode.

## 13. Resilience and Safety Requirements

- ProxySQL connection drops must not crash the agent.
- Use retries, backoff, jitter, and reconnect supervision.
- Bound all DB/Consul operations with context timeouts.
- Continue operating in degraded mode with explicit health/metrics signals when dependencies fail.
- Provide no-op mode that logs intended changes without writing to ProxySQL.

## 14. Testing and Delivery Requirements

- Maintain interface contracts around:
  - Consul clients/watchers
  - ProxySQL repository and promotion APIs
  - MySQL user source reader
  - reconcilers/apply engines
- Use DI to improve testability; include `samber/do`.
- Integration test environment must include:
  - `proxysql/proxysql` image for ProxySQL.
  - three MySQL instances with replication established.
  - Consul.
- Include Makefile targets for common local workflows (build/test/integration up/down/scenario runs).

## 15. Rollout and Migration Requirements

- Support rollout with no-op mode first.
- Replace existing consul-template and external reconciliation scripts once parity is demonstrated.
- Preserve script-equivalent failover rebalance behavior in-agent before script removal.
- Move toward durable ProxySQL state after rollout confidence (remove routine dependence on ProxySQL startup with `--initial`).

## 16. Clarifications Captured from Conversation

- Majority of agent behavior should be config-driven, not flag-driven.
- No local SQLite cache for delayed user deletions.
- Keep `sqlc` for ProxySQL table operations; remove only the SQLite-specific persistence path.
- Agent must watch both topology events and do periodic polling/reconciliation.
- Maintenance handling and server disappearance timers are required behaviors, not optional nice-to-haves.
