-- name: ListMainMySQLUsers :many
SELECT
  username,
  backend,
  password,
  active,
  frontend,
  default_hostgroup,
  default_schema,
  max_connections
FROM mysql_users
ORDER BY username, backend;

-- name: ListRuntimeMySQLUsers :many
SELECT
  username,
  backend,
  password,
  active,
  frontend,
  default_hostgroup,
  default_schema,
  max_connections
FROM runtime_mysql_users
ORDER BY username, backend;

-- name: UpsertMainMySQLUser :exec
REPLACE INTO mysql_users (
  username,
  backend,
  password,
  active,
  frontend,
  default_hostgroup,
  default_schema,
  max_connections
) VALUES (
  ?, ?, ?, ?, ?, ?, ?, ?
);

-- name: DeleteMainMySQLUser :exec
DELETE FROM mysql_users
WHERE username = ? AND backend = ?;
