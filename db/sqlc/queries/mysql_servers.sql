-- name: ListMainMySQLServers :many
SELECT
  hostgroup_id,
  hostname,
  port,
  status,
  weight,
  max_connections,
  max_replication_lag,
  use_ssl,
  comment
FROM mysql_servers
ORDER BY hostgroup_id, hostname, port;

-- name: ListRuntimeMySQLServers :many
SELECT
  hostgroup_id,
  hostname,
  port,
  status,
  weight,
  max_connections,
  max_replication_lag,
  use_ssl,
  comment
FROM runtime_mysql_servers
ORDER BY hostgroup_id, hostname, port;

-- name: UpsertMainMySQLServer :exec
INSERT INTO mysql_servers (
  hostgroup_id,
  hostname,
  port,
  status,
  weight,
  max_connections,
  max_replication_lag,
  use_ssl,
  comment
) VALUES (
  ?, ?, ?, ?, ?, ?, ?, ?, ?
)
ON DUPLICATE KEY UPDATE
  status = VALUES(status),
  weight = VALUES(weight),
  max_connections = VALUES(max_connections),
  max_replication_lag = VALUES(max_replication_lag),
  use_ssl = VALUES(use_ssl),
  comment = VALUES(comment);

-- name: DeleteMainMySQLServer :exec
DELETE FROM mysql_servers
WHERE hostgroup_id = ? AND hostname = ? AND port = ?;
