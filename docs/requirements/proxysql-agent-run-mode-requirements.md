# proxysql-agent Run-Mode Requirements and Build Plan

Date: 2026-02-07  
Project: `proxysql-agent`

## 1. Objective
Build a Go service (`proxysql-agent`) that runs alongside ProxySQL and continuously configures ProxySQL from live control-plane data, replacing file rendering via consul-template.

Primary outcomes:
- ProxySQL backend server topology and capacity are reconciled from Consul service catalog data.
- ProxySQL users are reconciled from MySQL (database is source of truth).
- Query caching/routing rules are reconciled from Consul KV/service metadata policy.
- Runtime promotion (`LOAD ... TO RUNTIME`) is safely and consistently managed by the agent.
- Hostgroup proliferation/pool segmentation is driven by static agent policy.
- No `bc-*` Go libraries are used.

## 2. Scope for First Pass
In scope:
- MySQL backends only.
- ProxySQL admin interface automation.
- Consul service and KV watchers.
- Periodic MySQL user sync to ProxySQL users.
- Static policy support in agent config (front-end limits, regex/default user policies).

Out of scope (first pass):
- PostgreSQL backend routing.
- Multi-cluster routing from one ProxySQL cluster to multiple DB clusters.
- Full replacement of every static `mysql_variables` tuning parameter.

## 3. Constraints and Inputs
Hard constraints from requirements:
- Language: Go.
- Logging: `zerolog`.
- SQL access layer: `sqlc` for normal SQL operations.
- Open-source libraries only.
- Do not use Go libraries whose module names start with `bc-`.
- Runtime model: one ProxySQL cluster maps 1:1 to one DB cluster.
- Agent takes an `upstream-service` argument (example: `db-store-1`).
- Required run-modes: `agent`, `stats`.
- Existing hostgroup semantics must be preserved: writer/read-write hostgroups are odd-numbered starting at `1`, and reader-only hostgroups are even-numbered starting at `2`.

Observed current state from `sample.config`:
- `mysql_servers`: 24 entries.
- `mysql_replication_hostgroups`: 8 entries.
- `mysql_hostgroup_attributes`: 14 entries.
- `mysql_query_rules`: 21 entries.
- `mysql_users`: 51 entries.
- `scheduler`: 2 external scripts (`update_mysql_servers_cmd`, `split_brain_blocker_cmd`).

Observed current state from `sample-consul-template.config`:
- DB node discovery comes from Consul node metadata (`.Meta.cluster`) and service tags.
- LB read/write addresses are inferred from service metadata (`data-access-mode=r|rw`).
- Two frontend LB interfaces are used for clients: one read-only path and one read-write path.
- Hostgroup IDs for resource groups are statically embedded in the template.
- Runtime behavior currently relies on generated file + ProxySQL loading behavior.

User decisions captured (2026-02-07):
- MySQL user source is MySQL 8.0.40 default system user tables.
- `mysql_replication_hostgroups.check_type` behavior should match current sample configuration (`read_only`) unless explicitly changed later.
- Hostgroup proliferation strategy should be statically defined in proxysql-agent configuration.
- User deletion should support configurable retention windows (grace period) before final removal from ProxySQL.
- User sync should prioritize state observed from the active MySQL writer node.
- Current startup uses ProxySQL `--initial`; rollout should include transition toward durable ProxySQL state without `--initial` once agent reconciliation is proven.

## 4. Key Technical Findings
1. ProxySQL admin interface is MySQL protocol, but command handling is ProxySQL-specific and includes non-standard SQL operations (for example `LOAD ... TO RUNTIME`, `SAVE ... TO DISK`).
2. ProxySQL replication hostgroup behavior is driven by `mysql_replication_hostgroups` and read-only checks (`check_type` supports `read_only`, `super_read_only`, and combinations).
3. Consul provides blocking query semantics (`X-Consul-Index` + `index`/`wait`), which should be used for efficient watches and low churn.
4. `sqlc` supports MySQL engine and typed query generation for normal SQL; ProxySQL-specific admin commands likely require a narrow escape hatch because they are not standard DML/DDL.

Inference: to satisfy “use sqlc” and still support ProxySQL admin commands, we should generate all normal queries with `sqlc` and isolate ProxySQL-only commands in a tiny, audited raw-exec layer.

## 5. Target Run-Mode Architecture
### 5.1 Process model
Single binary with required run-modes:
- `proxysql-agent agent`
- `proxysql-agent stats`

`agent` mode starts independent loops:
- Consul upstream service watcher loop.
- Consul KV watcher loop (query cache/rules).
- Periodic user sync loop (MySQL => ProxySQL).
- Periodic full reconciliation loop (safety net).
- ProxySQL connectivity supervisor loop (reconnect, retry, backoff, liveness guard).

`stats` mode responsibilities:
- Read ProxySQL stats/runtime tables and emit operational metrics.
- Expose health/diagnostic outputs without applying configuration mutations.

Optional utility subcommands:
- `proxysql-agent validate-config`
- `proxysql-agent dry-run`

### 5.2 Core components
- `internal/config`: load/validate static config and CLI flags.
- `internal/logging`: zerolog setup and context helpers.
- `internal/consul`: service + KV clients, blocking-query watch helpers, index handling.
- `internal/mysqlsource`: connects to upstream MySQL nodes for user/auth data and super_read_only bootstrap checks.
- `internal/proxysql`: sqlc-generated repository for config tables and runtime table reads.
- `internal/proxysql/promote`: controlled runtime promotion commands.
- `internal/reconcile`: desired-state builders + diff + apply planners.
- `internal/metrics`: Prometheus counters/histograms/gauges.
- `internal/health`: health evaluators for LB probing (config-staleness and sample-query probes).
- `internal/state`: local ephemeral durable store for retention windows (SQLite).

### 5.3 Desired-state model
Desired state should be explicit structs and hashable for idempotency:
- `DesiredServers` (hostgroup, endpoint, weight, max_connections, max_replication_lag, use_ssl).
- `DesiredReplicationHostgroups` (writer/reader pairs, check_type, optional max_writers policy source).
- `DesiredUsers` (username, password/hash, default_hostgroup, max_connections, frontend/backend).
- `DesiredQueryRules` (routing + cache TTL rules).
- `DesiredHostgroupPools` (pool name, writer/reader hostgroups, per-pool connection policy, optional init_connect).

### 5.4 Apply model
For each reconcile cycle:
1. Read current config tables from ProxySQL (`main` tables).
2. Compute diff by table/entity.
3. Apply changes in deterministic order.
4. Promote to runtime module-by-module.
5. Optionally save to disk (policy-driven).

Recommended promotion order:
1. `mysql_servers`
2. `mysql_replication_hostgroups`
3. `mysql_hostgroup_attributes`
4. `mysql_users`
5. `mysql_query_rules`

Use one in-process apply mutex to avoid overlapping promotions.

### 5.5 Health model for TCP load balancers
Health checks used by TCP LBs must support two dimensions:
- Config freshness/consistency check: proxy returns healthy only if desired state has been reconciled successfully within configured staleness thresholds.
- Query probe check: agent runs configured read/write probe queries through expected read-write/read-only paths and reports pass/fail.

Initial recommendation:
- Implement health checks inside `agent` mode via HTTP endpoints consumed by LB health checks.
- Keep an optional future `health` run-mode for one-shot probe execution if an external checker requires CLI execution semantics.

## 6. Configuration Contract (Proposed)
Required runtime inputs:
- `--upstream-service`: Consul service name for DB nodes.
- `--proxysql-admin-dsn`: ProxySQL admin DSN (6032 interface).
- `--consul-http-addr` and auth settings.
- `--mysql-source-dsn-template` or credentials source for upstream DB user-sync reads.

Policy config (file or env):
- `cluster_name`
- `hostgroup_proliferation` (static profile list used to generate N hostgroup pairs from discovered DB backends)
- `resource_groups` mapping to hostgroup IDs
- `lb_interfaces.read_write` and `lb_interfaces.read_only` (the two LB frontend IPs/interfaces)
- `lb_hostgroup_mapping` (explicit odd/even pair mapping, writer/read-write odd IDs and reader even IDs)
- `frontend_limits.default_max_connections`
- `frontend_limits.regex_rules[]` (regex + max connections + default hostgroup override)
- `user_sync.retention_ttl` (grace window before deleting users not found in source)
- `user_sync.state_db_path` (SQLite path for retention bookkeeping)
- `user_sync.writer_priority` (must prefer active writer node as source)
- `sync_intervals` (service watch fallback, user sync, full reconcile)
- `query_cache` policy source path/prefix
- `promote.save_to_disk` (bool)
- `health.config_staleness_threshold`
- `health.query_probes[]`
- `resilience.proxysql.max_retries`, `resilience.proxysql.backoff`, `resilience.proxysql.jitter`
- `dry_run` (bool)

`hostgroup_proliferation` should explicitly define pool segmentation policy, for example:
- `base_pair_start`: `{writer: 1, reader: 2}`
- `pair_increment`: `2` (writer/read-write always odd, reader always even)
- `pools[]`: each pool defines `name`, `writer_hostgroup`, `reader_hostgroup`, `max_connections`, optional `init_connect`, and mapping selectors (username/regex/service class)
- `services_pool`: dedicated profile for non-storeuser traffic (if enabled)

Consul service metadata contract for DB node services (new/standardized, required to create these services):
- `cluster` (string; must match agent `upstream-service` cluster context)
- `weight` (int)
- `max_connections` (int)
- `max_replication_lag` (int, seconds)
- `use_ssl` (bool, optional, default false)
- `status` (string, optional; e.g. `ONLINE`, `OFFLINE_SOFT`)
- `check_type` (string; first pass default `read_only`)
- `max_writers_in_group` (int, cluster-level policy key, can be repeated or moved to KV)

Optional Consul metadata keys:
- `role_preference` (optional)
- `maintenance_mode` (bool; if true, agent should drain/remove from active routing sets)
- `capacity_class` (string; optional override bucket for policy decisions)
- `az`/`zone` for topology-aware placement (future)

## 7. Library Plan (OSS, no `bc-*`)
Recommended libraries:
- `github.com/hashicorp/consul/api` for service/KV and blocking query support.
- `github.com/sqlc-dev/sqlc` for generated typed SQL access.
- `github.com/go-sql-driver/mysql` as `database/sql` driver.
- `github.com/rs/zerolog` for structured logs.
- `github.com/prometheus/client_golang` for metrics.
- `github.com/cenkalti/backoff/v4` for resilient retry policies.
- `github.com/go-playground/validator/v10` for config validation.
- `github.com/spf13/cobra` (+ optional `viper`) for CLI/config loading.

Notes:
- Avoid ORM usage for control-plane correctness and transparent SQL behavior.
- Keep raw SQL command usage limited to ProxySQL-specific runtime promotion commands.

## 8. sqlc Strategy for ProxySQL
Use `sqlc` for:
- Select/list/find operations over ProxySQL config tables.
- Insert/update/delete for servers/users/rules/hostgroups where syntax is accepted.
- Runtime table reads (`runtime_*`) for verification checks.

Use narrow raw `ExecContext` wrappers for:
- `LOAD MYSQL ... TO RUNTIME`
- `SAVE MYSQL ... TO DISK`
- Any ProxySQL-only command not parsable by sqlc/MySQL grammar.

Guardrails:
- Centralize raw commands in one package.
- Unit-test command strings.
- Emit audit logs for every promotion command.

### 8.1 ProxySQL connection durability and fault tolerance
The agent must remain alive through transient ProxySQL/admin connectivity failures and should not crash on dropped SQL connections.

Required behavior:
- Connection retries with exponential backoff + jitter for all ProxySQL admin operations.
- Recreate broken `database/sql` connections/pools automatically.
- Bound operation timeouts and context cancellation for all queries/promotions.
- Idempotent reconcile loops so partial failures can be retried safely.
- Distinguish transient vs terminal errors in logs/metrics.
- Continue process run-loop even after repeated failures (degraded mode), with clear health signal and alerts.

## 9. Multi-Step Implementation Plan
### Step 1: Bootstrap project skeleton
Deliverables:
- Go module, CLI scaffold with `agent` and `stats` modes, config loader, zerolog wiring.
- Health and readiness endpoints.
- Base resilient SQL client wrapper (timeouts, retries, reconnect supervision).
Acceptance:
- `agent` and `stats` modes start and exit cleanly.

### Step 2: Define config schema and validation
Deliverables:
- Typed config structs and validation rules.
- Example config with regex/default user connection policies.
- Hostgroup proliferation schema (odd/even writer-reader pairing and pool segmentation).
- LB interface and health probe policy schema.
Acceptance:
- Invalid config fails fast with actionable errors.

### Step 3: Build ProxySQL data layer with sqlc
Deliverables:
- SQL schema snapshots and query files.
- Generated queries for relevant ProxySQL tables.
- Repository interfaces for reconcilers.
Acceptance:
- Read/write integration tests against local ProxySQL container pass.

### Step 4: Implement ProxySQL promotion manager
Deliverables:
- Promotion command wrapper and apply transaction orchestration.
- Module-level promote/save toggles.
Acceptance:
- Controlled test updates become visible in runtime tables after promotion.

### Step 5: Implement Consul watcher subsystem
Deliverables:
- Service watcher (`/health/service/:service` and/or catalog source).
- KV watcher for query cache/policy keys.
- Correct index reset handling for blocking queries.
- Metadata parser/validator for required DB service metadata keys.
Acceptance:
- Simulated Consul updates trigger exactly one reconcile event per change window.

### Step 6: Implement bootstrap topology probe
Deliverables:
- Initial direct node checks for `@@super_read_only` across upstream nodes.
- Initial writer/reader determination fallback logic.
Acceptance:
- Fresh ProxySQL node can determine initial hostgroup placement from live DB state.

### Step 7: Implement server and hostgroup reconciler
Deliverables:
- Desired-state builder from Consul metadata + static policy.
- Diff/apply for `mysql_servers`, `mysql_replication_hostgroups`, `mysql_hostgroup_attributes`.
Acceptance:
- Add/remove/weight/max_connections changes in Consul are reflected in ProxySQL runtime.

### Step 8: Implement MySQL user sync reconciler
Deliverables:
- Source-of-truth user fetch from MySQL 8.0.40 system tables.
- Mapping rules to ProxySQL `mysql_users` including default/regex policy overlays.
- Safe upsert/deactivate logic with configurable retention grace period.
- SQLite-backed local retention state tracking keyed by username/source-cluster.
Acceptance:
- New/changed/removed users in MySQL are reflected in ProxySQL with bounded lag.

### Step 9: Implement query rules/cache reconciler
Deliverables:
- KV/service policy parsing for cache/routing rules.
- Deterministic rule ID strategy and conflict handling.
Acceptance:
- Rule changes in Consul appear in ProxySQL and are promoted successfully.

### Step 10: Reliability and observability hardening
Deliverables:
- Metrics for watch lag, reconcile duration, apply counts, errors, promotions.
- Structured logs for decision points and diffs.
- Retry, jitter, and circuit-break behavior for control-plane outages.
- `stats` mode metric export and runtime diagnostics.
- LB-facing health endpoints that report config freshness and optional query-probe success.
Acceptance:
- Failure injection tests show bounded retries and no uncontrolled loops.

### Step 11: Integration and end-to-end test suite
Deliverables:
- Docker compose integration environment (ProxySQL + MySQL nodes + Consul).
- Scenario tests for topology flips, metadata change, user churn, and Consul outages.
Acceptance:
- CI suite passes and validates key invariants.

### Step 12: Migration and rollout plan
Deliverables:
- Runbook for disabling consul-template and enabling agent mode.
- Canary deployment procedure and rollback instructions.
- ProxySQL startup flag migration plan (`--initial` removal after durability validation).
Acceptance:
- Canary success criteria met with no routing regressions.

## 10. Infrastructure Changes Needed Beyond Existing Notes
1. Standardize and enforce DB node service metadata in Consul.
2. Define Consul ACL policy/token for the agent (`service:read`, `node:read`, `key:read` for relevant prefixes).
3. Create dedicated MySQL source user for user-sync and topology probes with minimum grants.
4. Create dedicated ProxySQL admin credential for agent writes (scoped operationally, rotated via secret manager).
5. Add network policy/firewall rules from ProxySQL hosts to all upstream DB nodes for probe + user sync.
6. Deploy agent service unit (systemd/Kubernetes) with restart policies and resource limits.
7. Allocate local persistent path for agent SQLite retention state (for user grace-period lifecycle).
8. Add monitoring/alerts for reconcile failures, stale state age, promotion failures, and degraded SQL connectivity.
9. Decommission consul-template pipeline and existing scheduler script dependencies once parity is proven.
10. After rollout validation, remove ProxySQL `--initial` startup flag to preserve local durable state across restarts.

## 11. Risks and Mitigations
Risk: split-brain writer perception during bootstrap.  
Mitigation: verify `super_read_only` across all nodes before first placement and keep `max_writers` guardrails.

Risk: rapid Consul churn causing hot reconcile loops.  
Mitigation: debounce window + rate limit + full periodic reconcile fallback.

Risk: unintended user lockouts from sync mistakes.  
Mitigation: dry-run mode, allowlist/denylist controls, staged rollout with shadow comparisons.

Risk: ProxySQL non-standard SQL edges with sqlc.  
Mitigation: strict separation between sqlc-generated CRUD and audited raw promotion command wrapper.

Risk: stale/incorrect local retention state (SQLite) may delay intended user removals.  
Mitigation: TTL-driven cleanup, checksums against source-of-truth snapshots, and safe fallback to deactivate-first behavior.

Risk: LB health checks may mark nodes healthy while config is stale.  
Mitigation: include explicit config-staleness checks in health endpoint and fail health when freshness SLO is exceeded.

## 12. Open Questions and Required Consul Inputs
Resolved from latest discussion:
1. MySQL user source is default MySQL 8.0.40 system tables.
2. `check_type` should match current sample behavior (`read_only`) for first pass.
3. Hostgroup proliferation is static policy in agent configuration.
4. User removal needs retention grace period behavior.

Still open:
1. Password representation: should ProxySQL receive cleartext password, `caching_sha2_password` hash, `mysql_native_password` hash, or a per-plugin mapping?
2. What is the required maximum propagation delay for user changes (target SLO)?
3. Should agent write `SAVE ... TO DISK` on every successful reconcile, or checkpointed intervals only?
4. If Consul is unavailable but ProxySQL is reachable, should agent freeze last good state, run periodic local reconciliation only, or fail health immediately?
5. Should the first pass manage `proxysql_servers` cluster membership, or leave it unmanaged?
6. Query-cache policy source: keep in Consul KV, or move to a different control plane?
7. Should we preserve all static rules currently present in `sample.config`, or allow agent to own full `mysql_query_rules` table subsets only?
8. Is orchestrator integration direct (API polling) or indirect via MySQL role indicators only?
9. What rollout strategy is preferred: per-cluster canary, percentage rollout, or environment-tier rollout?

Required from you to define new Consul DB service registrations:
1. Confirm service name pattern: is it exactly one service name per DB cluster (for example `db-store-1`)?
2. Confirm required metadata keys and units:
   - `weight` (int)
   - `max_connections` (int)
   - `max_replication_lag` (seconds int)
   - `check_type` (string; default `read_only`)
   - `max_writers_in_group` (int)
3. Confirm optional metadata keys to support now vs later:
   - `maintenance_mode` (bool)
   - `use_ssl` (bool)
   - `role_preference` (string)
4. Confirm where cluster-level fields live: repeated on each service instance metadata vs dedicated Consul KV path.

## 13. Suggested First Implementation Slice
Implement first in this order for fastest value with lowest risk:
1. Step 1-4 (framework + ProxySQL access + promotion).
2. Step 5 + Step 7 (service watch + server/hostgroup reconciliation).
3. Step 8 (user sync).
4. Step 9 (query caching reconciliation).

This yields early replacement of consul-template server management while deferring the higher-risk user and cache policy layers.

## 14. Source References
- ProxySQL main runtime tables and semantics: https://proxysql.com/documentation/main-runtime/
- ProxySQL admin schema and protocol behavior: https://proxysql.com/documentation/the-admin-schemas/
- ProxySQL admin interface usage and 6032 details: https://proxysql.com/documentation/step-by-step-installation-guide/
- ProxySQL monitor/read-only variables: https://proxysql.com/documentation/global-variables/mysql-monitor-variables/
- ProxySQL admin password hashing notes: https://proxysql.com/documentation/global-variables/admin-variables/
- Consul blocking query behavior: https://developer.hashicorp.com/consul/api-docs/features/blocking
- Consul health service endpoint docs: https://developer.hashicorp.com/consul/api-docs/health
- Consul catalog/service metadata docs: https://developer.hashicorp.com/consul/api-docs/catalog
- Consul Go API (`QueryOptions`, `Health.Service`, `KV.List`): https://pkg.go.dev/github.com/hashicorp/consul/api
- sqlc config and engine support: https://docs.sqlc.dev/en/latest/reference/config.html
- sqlc query annotations: https://docs.sqlc.dev/en/latest/reference/query-annotations.html
- sqlc database support matrix: https://docs.sqlc.dev/en/latest/reference/language-support.html
- zerolog repository/docs: https://github.com/rs/zerolog
- go mysql driver: https://github.com/go-sql-driver/mysql
