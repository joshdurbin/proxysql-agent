#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
COMPOSE_FILE="$ROOT_DIR/test/integration/docker-compose.yml"

echo "[integration] using compose file: $COMPOSE_FILE"
echo "[integration] this script assumes proxysql-agent is already running against the integration environment"

echo "[integration] scenario 1: topology probe sanity"
docker compose -f "$COMPOSE_FILE" exec -T mysql-writer mysql -uroot -prootpass -e "SELECT @@super_read_only AS writer_super_ro"
docker compose -f "$COMPOSE_FILE" exec -T mysql-reader mysql -uroot -prootpass -e "SELECT @@super_read_only AS reader_super_ro"

echo "[integration] scenario 2: user churn"
docker compose -f "$COMPOSE_FILE" exec -T mysql-writer mysql -uroot -prootpass -e "CREATE USER IF NOT EXISTS 'integration_user'@'%' IDENTIFIED BY 'integration_pass'"
echo "[integration] created integration_user; wait for user sync interval and verify in ProxySQL:"
echo "  mysql -h127.0.0.1 -P6032 -uadmin -padmin -e \"SELECT username FROM mysql_users WHERE username='integration_user'\""

echo "[integration] scenario 3: query rule kv update"
docker compose -f "$COMPOSE_FILE" exec -T consul consul kv put proxysql/query-rules/by-db-cluster/integration-rule \
  'active: true
match_digest: "^SELECT 1$"
destination_hostgroup: 2
cache_ttl: 1000
apply: true
comment: "integration rule"'
echo "[integration] pushed KV rule; wait for reconcile and verify in ProxySQL mysql_query_rules"

echo "[integration] scenario 4: consul outage simulation"
docker compose -f "$COMPOSE_FILE" stop consul
echo "[integration] consul stopped. check agent health endpoint for stale-config behavior."
echo "[integration] restarting consul..."
docker compose -f "$COMPOSE_FILE" start consul

echo "[integration] scenarios completed"
