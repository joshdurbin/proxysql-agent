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
INSERT INTO mysql_query_rules (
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
)
ON DUPLICATE KEY UPDATE
  active = VALUES(active),
  username = VALUES(username),
  schemaname = VALUES(schemaname),
  proxy_addr = VALUES(proxy_addr),
  digest = VALUES(digest),
  match_digest = VALUES(match_digest),
  destination_hostgroup = VALUES(destination_hostgroup),
  cache_ttl = VALUES(cache_ttl),
  apply = VALUES(apply),
  comment = VALUES(comment);

-- name: DeleteMainMySQLQueryRule :exec
DELETE FROM mysql_query_rules
WHERE rule_id = ?;
