-- name: ListMainMySQLHostgroupAttributes :many
SELECT
  hostgroup_id,
  max_num_online_servers,
  init_connect
FROM mysql_hostgroup_attributes
ORDER BY hostgroup_id;

-- name: ListRuntimeMySQLHostgroupAttributes :many
SELECT
  hostgroup_id,
  max_num_online_servers,
  init_connect
FROM runtime_mysql_hostgroup_attributes
ORDER BY hostgroup_id;

-- name: UpsertMainMySQLHostgroupAttribute :exec
INSERT INTO mysql_hostgroup_attributes (
  hostgroup_id,
  max_num_online_servers,
  init_connect
) VALUES (
  ?, ?, ?
)
ON DUPLICATE KEY UPDATE
  max_num_online_servers = VALUES(max_num_online_servers),
  init_connect = VALUES(init_connect);

-- name: DeleteMainMySQLHostgroupAttribute :exec
DELETE FROM mysql_hostgroup_attributes
WHERE hostgroup_id = ?;
