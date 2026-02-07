#!/usr/bin/env bash
set -euo pipefail

ROOT_PASSWORD="${MYSQL_ROOT_PASSWORD:-rootpass}"
REPLICATION_USER="${REPLICATION_USER:-repl}"
REPLICATION_PASSWORD="${REPLICATION_PASSWORD:-replpass}"
WRITER_HOST="${WRITER_HOST:-mysql-writer}"
WRITER_PORT="${WRITER_PORT:-3306}"
REPLICA_HOSTS=("${REPLICA_1_HOST:-mysql-replica-1}" "${REPLICA_2_HOST:-mysql-replica-2}")

mysql_ping() {
	local host="$1"
	mysqladmin --protocol=TCP -h "$host" -uroot "-p${ROOT_PASSWORD}" ping --silent >/dev/null 2>&1
}

mysql_exec() {
	local host="$1"
	local sql="$2"
	mysql --protocol=TCP -h "$host" -uroot "-p${ROOT_PASSWORD}" --connect-timeout=5 -e "$sql"
}

wait_for_mysql() {
	local host="$1"
	echo "[replication-bootstrap] waiting for mysql at ${host}"
	until mysql_ping "$host"; do
		sleep 2
	done
	echo "[replication-bootstrap] mysql is reachable at ${host}"
}

wait_for_replica_started() {
	local host="$1"
	local status=""
	echo "[replication-bootstrap] waiting for replication to run on ${host}"
	until status="$(mysql_exec "$host" "SHOW REPLICA STATUS\\G")" && \
		echo "$status" | grep -q "Replica_IO_Running: Yes" && \
		echo "$status" | grep -q "Replica_SQL_Running: Yes"; do
		sleep 2
	done
	echo "[replication-bootstrap] replication is running on ${host}"
}

wait_for_mysql "${WRITER_HOST}"
for replica in "${REPLICA_HOSTS[@]}"; do
	wait_for_mysql "${replica}"
done

for replica in "${REPLICA_HOSTS[@]}"; do
	echo "[replication-bootstrap] configuring ${replica} -> ${WRITER_HOST}:${WRITER_PORT}"
	mysql_exec "$replica" "STOP REPLICA;" >/dev/null 2>&1 || true
	mysql_exec "$replica" "RESET REPLICA ALL;" >/dev/null 2>&1 || true
	mysql_exec "$replica" "
CHANGE REPLICATION SOURCE TO
  SOURCE_HOST='${WRITER_HOST}',
  SOURCE_PORT=${WRITER_PORT},
  SOURCE_USER='${REPLICATION_USER}',
  SOURCE_PASSWORD='${REPLICATION_PASSWORD}',
  SOURCE_AUTO_POSITION=1,
  GET_SOURCE_PUBLIC_KEY=1;
START REPLICA;
"
	wait_for_replica_started "$replica"
	mysql_exec "$replica" "SET GLOBAL read_only = ON; SET GLOBAL super_read_only = ON;"
done

echo "[replication-bootstrap] done"
