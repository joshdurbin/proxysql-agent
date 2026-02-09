-- name: ListMainMySQLReplicationHostgroups :many
SELECT
  writer_hostgroup,
  reader_hostgroup,
  check_type,
  comment
FROM mysql_replication_hostgroups
ORDER BY writer_hostgroup, reader_hostgroup;

-- name: ListRuntimeMySQLReplicationHostgroups :many
SELECT
  writer_hostgroup,
  reader_hostgroup,
  check_type,
  comment
FROM runtime_mysql_replication_hostgroups
ORDER BY writer_hostgroup, reader_hostgroup;

-- name: UpsertMainMySQLReplicationHostgroup :exec
REPLACE INTO mysql_replication_hostgroups (
  writer_hostgroup,
  reader_hostgroup,
  check_type,
  comment
) VALUES (
  ?, ?, ?, ?
);

-- name: DeleteMainMySQLReplicationHostgroup :exec
DELETE FROM mysql_replication_hostgroups
WHERE writer_hostgroup = ? AND reader_hostgroup = ?;
