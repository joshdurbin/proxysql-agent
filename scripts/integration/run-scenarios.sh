#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
COMPOSE_FILE="$ROOT_DIR/test/integration/docker-compose.yml"
CLUSTER_NAME="${CLUSTER_NAME:-db-store-1}"
UPSTREAM_SERVICE="${UPSTREAM_SERVICE:-db-store-1}"
CONSUL_HTTP_ADDR="${CONSUL_HTTP_ADDR:-http://127.0.0.1:8500}"
CONSUL_TOKEN="${CONSUL_TOKEN:-}"
AGENT_HEALTH_URL="${AGENT_HEALTH_URL:-http://127.0.0.1:18080/healthz}"

if docker compose version >/dev/null 2>&1; then
  COMPOSE_CMD=(docker compose)
elif command -v docker-compose >/dev/null 2>&1; then
  COMPOSE_CMD=(docker-compose)
else
  echo "[integration] docker compose CLI not found (tried 'docker compose' and 'docker-compose')" >&2
  exit 1
fi

compose() {
  "${COMPOSE_CMD[@]}" -f "$COMPOSE_FILE" "$@"
}

log() {
  printf '[integration] %s\n' "$*"
}

mysql_admin_exec() {
  local query="$1"
  compose exec -T proxysql mysql -h127.0.0.1 -P6032 -uadmin -padmin -Nse "$query"
}

mysql_admin_scalar() {
  local query="$1"
  mysql_admin_exec "$query" | tr -d '[:space:]'
}

mysql_node_exec() {
  local service="$1"
  local query="$2"
  compose exec -T "$service" mysql -uroot -prootpass -Nse "$query"
}

consul_register_json() {
  local payload="$1"
  if [ -n "$CONSUL_TOKEN" ]; then
    curl -fsS -H "X-Consul-Token: ${CONSUL_TOKEN}" \
      -X PUT "$CONSUL_HTTP_ADDR/v1/agent/service/register" \
      --data "$payload" >/dev/null
  else
    curl -fsS -X PUT "$CONSUL_HTTP_ADDR/v1/agent/service/register" \
      --data "$payload" >/dev/null
  fi
}

register_db_service() {
  local id="$1"
  local address="$2"
  local weight="$3"
  local max_connections="$4"
  local max_replication_lag="$5"
  local maintenance_mode="$6"

  consul_register_json "{\"ID\":\"$id\",\"Name\":\"$UPSTREAM_SERVICE\",\"Address\":\"$address\",\"Port\":3306,\"Meta\":{\"cluster\":\"$CLUSTER_NAME\",\"weight\":\"$weight\",\"max_connections\":\"$max_connections\",\"max_replication_lag\":\"$max_replication_lag\",\"check_type\":\"read_only\",\"max_writers_in_group\":\"1\",\"maintenance_mode\":\"$maintenance_mode\",\"status\":\"ONLINE\"}}"
}

register_peer_service() {
  local id="$1"
  local maintenance_mode="$2"

  consul_register_json "{\"ID\":\"$id\",\"Name\":\"proxysql-agent\",\"Address\":\"10.0.99.2\",\"Port\":18080,\"Meta\":{\"cluster\":\"$CLUSTER_NAME\",\"upstream_service\":\"$UPSTREAM_SERVICE\",\"maintenance_mode\":\"$maintenance_mode\"}}"
}

wait_until() {
  local description="$1"
  local timeout_seconds="$2"
  shift 2

  local start
  start="$(date +%s)"

  while true; do
    if "$@"; then
      log "PASS: $description"
      return 0
    fi

    local now
    now="$(date +%s)"
    if [ $((now - start)) -ge "$timeout_seconds" ]; then
      dump_diagnostics
      log "FAIL: timeout waiting for: $description"
      exit 1
    fi
    sleep 2
  done
}

proxy_admin_ready() {
  [ "$(mysql_admin_scalar 'SELECT 1')" = "1" ]
}

replica_running() {
  local service="$1"
  local status
  status="$(compose exec -T "$service" mysql -uroot -prootpass -e 'SHOW REPLICA STATUS\G' 2>/dev/null || true)"
  echo "$status" | grep -q 'Replica_IO_Running: Yes' && echo "$status" | grep -q 'Replica_SQL_Running: Yes'
}

agent_healthy() {
  [ "$(curl -s -o /dev/null -w '%{http_code}' "$AGENT_HEALTH_URL")" = "200" ]
}

agent_unhealthy() {
  [ "$(curl -s -o /dev/null -w '%{http_code}' "$AGENT_HEALTH_URL")" = "503" ]
}

reader_rows_seeded() {
  [ "$(mysql_admin_scalar 'SELECT COUNT(*) FROM mysql_servers WHERE hostgroup_id = 2')" = "3" ]
}

max_connections_at_reader() {
  local expected="$1"
  [ "$(mysql_admin_scalar "SELECT COUNT(*) FROM mysql_servers WHERE hostgroup_id = 2 AND max_connections = ${expected}")" = "3" ]
}

reader_host_status() {
  local hostname="$1"
  local expected_status="$2"
  [ "$(mysql_admin_scalar "SELECT COUNT(*) FROM mysql_servers WHERE hostgroup_id = 2 AND hostname = '${hostname}' AND status = '${expected_status}'")" = "1" ]
}

runtime_writer_is() {
  local hostname="$1"
  [ "$(mysql_admin_scalar "SELECT COUNT(*) FROM runtime_mysql_servers WHERE hostgroup_id = 1 AND hostname = '${hostname}' AND status = 'ONLINE'")" = "1" ]
}

weights_rebalanced_after_failover() {
  local writer_row
  local demoted_writer_row
  local replica_row

  writer_row="$(mysql_admin_scalar "SELECT COUNT(*) FROM mysql_servers WHERE hostgroup_id = 1 AND hostname = 'mysql-replica-1' AND weight = 1 AND max_replication_lag = 0")"
  demoted_writer_row="$(mysql_admin_scalar "SELECT COUNT(*) FROM mysql_servers WHERE hostgroup_id = 2 AND hostname = 'mysql-writer' AND weight = 1000000 AND max_replication_lag = 300")"
  replica_row="$(mysql_admin_scalar "SELECT COUNT(*) FROM mysql_servers WHERE hostgroup_id = 2 AND hostname = 'mysql-replica-2' AND weight = 1000000 AND max_replication_lag = 300")"

  [ "$writer_row" = "1" ] && [ "$demoted_writer_row" = "1" ] && [ "$replica_row" = "1" ]
}

query_rule_present() {
  [ "$(mysql_admin_scalar "SELECT COUNT(*) FROM mysql_query_rules WHERE comment LIKE '[proxysql-agent]%' AND match_digest = '^SELECT 1$'")" = "1" ]
}

proxysql_user_present() {
  local username="$1"
  [ "$(mysql_admin_scalar "SELECT COUNT(*) FROM mysql_users WHERE username = '${username}'")" = "1" ]
}

proxysql_user_absent() {
  local username="$1"
  [ "$(mysql_admin_scalar "SELECT COUNT(*) FROM mysql_users WHERE username = '${username}'")" = "0" ]
}

dump_diagnostics() {
  log "--- diagnostics: compose ps ---"
  compose ps || true
  log "--- diagnostics: proxysql-agent logs ---"
  compose logs --no-color --tail=200 proxysql-agent || true
  log "--- diagnostics: proxysql logs ---"
  compose logs --no-color --tail=150 proxysql || true
  log "--- diagnostics: consul logs ---"
  compose logs --no-color --tail=150 consul || true
  log "--- diagnostics: mysql_servers ---"
  mysql_admin_exec "SELECT hostgroup_id, hostname, port, status, weight, max_connections, max_replication_lag FROM mysql_servers ORDER BY hostgroup_id, hostname" || true
  log "--- diagnostics: runtime_mysql_servers ---"
  mysql_admin_exec "SELECT hostgroup_id, hostname, port, status, weight, max_connections, max_replication_lag FROM runtime_mysql_servers ORDER BY hostgroup_id, hostname" || true
}

cleanup() {
  compose exec -T consul consul maint -disable >/dev/null 2>&1 || true
}
trap cleanup EXIT

log "using compose file: $COMPOSE_FILE"
log "starting integration stack"
compose up -d consul mysql-writer mysql-replica-1 mysql-replica-2 mysql-replication-bootstrap proxysql proxysql-agent

wait_until "ProxySQL admin reachable" 180 proxy_admin_ready
wait_until "replica 1 replication running" 180 replica_running mysql-replica-1
wait_until "replica 2 replication running" 180 replica_running mysql-replica-2

log "registering upstream database services in consul"
register_db_service "${CLUSTER_NAME}-writer" "mysql-writer" "100" "90" "0" "false"
register_db_service "${CLUSTER_NAME}-replica-1" "mysql-replica-1" "100" "90" "0" "false"
register_db_service "${CLUSTER_NAME}-replica-2" "mysql-replica-2" "100" "90" "0" "false"

wait_until "agent health is passing" 240 agent_healthy
wait_until "reader hostgroup rows are seeded" 240 reader_rows_seeded
wait_until "reader hostgroup max_connections reflects 1 active peer" 240 max_connections_at_reader 90

log "adding active peer service to force connection redistribution"
register_peer_service "${CLUSTER_NAME}-peer-extra" "false"
wait_until "reader max_connections redistributed for 2 active peers" 240 max_connections_at_reader 45

log "marking extra peer in maintenance mode"
register_peer_service "${CLUSTER_NAME}-peer-extra" "true"
wait_until "reader max_connections restored for 1 active peer" 240 max_connections_at_reader 90

log "marking replica-2 service in maintenance mode"
register_db_service "${CLUSTER_NAME}-replica-2" "mysql-replica-2" "100" "90" "0" "true"
wait_until "replica-2 marked OFFLINE_SOFT" 240 reader_host_status mysql-replica-2 OFFLINE_SOFT

log "bringing replica-2 service back in service"
register_db_service "${CLUSTER_NAME}-replica-2" "mysql-replica-2" "100" "90" "0" "false"
wait_until "replica-2 returned to ONLINE" 240 reader_host_status mysql-replica-2 ONLINE

log "forcing failover: mysql-replica-1 promoted, mysql-writer demoted"
mysql_node_exec mysql-writer "SET GLOBAL super_read_only = ON; SET GLOBAL read_only = ON;"
mysql_node_exec mysql-replica-1 "SET GLOBAL read_only = OFF; SET GLOBAL super_read_only = OFF;"
compose exec -T consul consul kv put "mysql/source/${CLUSTER_NAME}/failover-marker" "$(date +%s)" >/dev/null

wait_until "runtime writer hostgroup moved to mysql-replica-1" 300 runtime_writer_is mysql-replica-1
compose exec -T consul consul kv put "mysql/source/${CLUSTER_NAME}/rebalance-marker" "$(date +%s)" >/dev/null
wait_until "weights and replication lag thresholds rebalanced" 300 weights_rebalanced_after_failover

log "writing query rule policy in consul kv"
compose exec -T consul consul kv put "proxysql/query-rules/by-db-cluster/${CLUSTER_NAME}/integration-rule" \
  'active: true
match_digest: "^SELECT 1$"
destination_hostgroup: 2
cache_ttl: 1000
apply: true
comment: "integration rule"' >/dev/null
wait_until "managed query rule reconciled" 180 query_rule_present

log "verifying malformed query policy does not wipe managed rules"
compose exec -T consul consul kv put "proxysql/query-rules/by-db-cluster/${CLUSTER_NAME}/invalid-rule" \
  'active: true
comment: "missing selectors"' >/dev/null
compose exec -T consul consul kv delete "proxysql/query-rules/by-db-cluster/${CLUSTER_NAME}/integration-rule" >/dev/null
wait_until "managed query rule retained when kv payload is invalid" 120 query_rule_present
compose exec -T consul consul kv put "proxysql/query-rules/by-db-cluster/${CLUSTER_NAME}/integration-rule" \
  'active: true
match_digest: "^SELECT 1$"
destination_hostgroup: 2
cache_ttl: 1000
apply: true
comment: "integration rule"' >/dev/null
compose exec -T consul consul kv delete "proxysql/query-rules/by-db-cluster/${CLUSTER_NAME}/invalid-rule" >/dev/null
wait_until "managed query rule restored after invalid payload cleanup" 120 query_rule_present

log "validating immediate user sync from mysql source"
mysql_node_exec mysql-replica-1 "CREATE USER IF NOT EXISTS 'integration_user'@'%' IDENTIFIED BY 'integration_pass';"
wait_until "integration_user synced to ProxySQL" 180 proxysql_user_present integration_user
mysql_node_exec mysql-replica-1 "DROP USER IF EXISTS 'integration_user'@'%';"
wait_until "integration_user removed from ProxySQL" 180 proxysql_user_absent integration_user

log "enabling local consul maintenance and expecting health failure"
compose exec -T consul consul maint -enable -reason "integration maintenance" >/dev/null
wait_until "agent health fails while local consul is in maintenance" 120 agent_unhealthy
compose exec -T consul consul maint -disable >/dev/null
wait_until "agent health recovers after maintenance" 120 agent_healthy

log "all integration scenarios passed"
