-- name: ListMainMySQLQueryRules :many
SELECT
  rule_id,
  active,
  username,
  schemaname,
  proxy_addr,
  digest,
  match_digest,
  destination_hostgroup,
  cache_ttl,
  apply,
  comment
FROM mysql_query_rules
ORDER BY rule_id;

-- name: ListRuntimeMySQLQueryRules :many
SELECT
  rule_id,
  active,
  username,
  schemaname,
  proxy_addr,
  digest,
  match_digest,
  destination_hostgroup,
  cache_ttl,
  apply,
  comment
FROM runtime_mysql_query_rules
ORDER BY rule_id;

-- name: UpsertMainMySQLQueryRule :exec
REPLACE INTO mysql_query_rules (
  rule_id,
  active,
  username,
  schemaname,
  proxy_addr,
  digest,
  match_digest,
  destination_hostgroup,
  cache_ttl,
  apply,
  comment
) VALUES (
  ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
);

-- name: DeleteMainMySQLQueryRule :exec
DELETE FROM mysql_query_rules
WHERE rule_id = ?;
