#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
COMPOSE_FILE="$ROOT_DIR/test/integration/docker-compose.yml"
CLUSTER_NAME="${CLUSTER_NAME:-db-store-1}"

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

echo "[integration] using compose file: $COMPOSE_FILE"
echo "[integration] this script assumes proxysql-agent is already running against the integration environment"

echo "[integration] scenario 1: topology probe sanity"
compose exec -T mysql-writer mysql -uroot -prootpass -e "SELECT @@super_read_only AS writer_super_ro"
compose exec -T mysql-replica-1 mysql -uroot -prootpass -e "SELECT @@super_read_only AS replica_1_super_ro"
compose exec -T mysql-replica-2 mysql -uroot -prootpass -e "SELECT @@super_read_only AS replica_2_super_ro"
compose exec -T mysql-replica-1 sh -lc \
  "mysql -uroot -prootpass -e \"SHOW REPLICA STATUS\\\\G\" | egrep 'Source_Host|Replica_IO_Running|Replica_SQL_Running'"
compose exec -T mysql-replica-2 sh -lc \
  "mysql -uroot -prootpass -e \"SHOW REPLICA STATUS\\\\G\" | egrep 'Source_Host|Replica_IO_Running|Replica_SQL_Running'"

echo "[integration] scenario 2: user churn"
compose exec -T mysql-writer mysql -uroot -prootpass -e "CREATE USER IF NOT EXISTS 'integration_user'@'%' IDENTIFIED BY 'integration_pass'"
echo "[integration] created integration_user; wait for user sync interval and verify in ProxySQL:"
echo "  mysql -h127.0.0.1 -P6032 -uadmin -padmin -e \"SELECT username FROM mysql_users WHERE username='integration_user'\""

echo "[integration] scenario 3: query rule kv update"
compose exec -T consul consul kv put "proxysql/query-rules/by-db-cluster/${CLUSTER_NAME}/integration-rule" \
  'active: true
match_digest: "^SELECT 1$"
destination_hostgroup: 2
cache_ttl: 1000
apply: true
comment: "integration rule"'
echo "[integration] pushed KV rule; wait for reconcile and verify in ProxySQL mysql_query_rules"

echo "[integration] scenario 4: consul outage simulation"
compose stop consul
echo "[integration] consul stopped. check agent health endpoint for stale-config behavior."
echo "[integration] restarting consul..."
compose start consul

echo "[integration] scenarios completed"
