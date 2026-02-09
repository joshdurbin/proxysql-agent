-- name: ListMainMySQLReplicationHostgroups :many
SELECT
  writer_hostgroup,
  reader_hostgroup,
  max_writers,
  check_type,
  comment
FROM mysql_replication_hostgroups
ORDER BY writer_hostgroup, reader_hostgroup;

-- name: ListRuntimeMySQLReplicationHostgroups :many
SELECT
  writer_hostgroup,
  reader_hostgroup,
  max_writers,
  check_type,
  comment
FROM runtime_mysql_replication_hostgroups
ORDER BY writer_hostgroup, reader_hostgroup;

-- name: UpsertMainMySQLReplicationHostgroup :exec
INSERT INTO mysql_replication_hostgroups (
  writer_hostgroup,
  reader_hostgroup,
  max_writers,
  check_type,
  comment
) VALUES (
  ?, ?, ?, ?, ?
)
ON DUPLICATE KEY UPDATE
  max_writers = VALUES(max_writers),
  check_type = VALUES(check_type),
  comment = VALUES(comment);

-- name: DeleteMainMySQLReplicationHostgroup :exec
DELETE FROM mysql_replication_hostgroups
WHERE writer_hostgroup = ? AND reader_hostgroup = ?;
