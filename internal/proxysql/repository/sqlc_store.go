package repository

import (
	"context"

	proxysqlsqlc "github.com/joshdurbin/proxysql-agent/internal/proxysql/sqlc"
)

var _ Store = (*SQLCStore)(nil)

// SQLCStore is a table repository implementation backed by sqlc-generated queries.
type SQLCStore struct {
	queries *proxysqlsqlc.Queries
}

func NewSQLCStore(db proxysqlsqlc.DBTX) *SQLCStore {
	return &SQLCStore{queries: proxysqlsqlc.New(db)}
}

func (s *SQLCStore) ListMainMySQLServers(ctx context.Context) ([]proxysqlsqlc.MysqlServer, error) {
	return s.queries.ListMainMySQLServers(ctx)
}

func (s *SQLCStore) ListRuntimeMySQLServers(ctx context.Context) ([]proxysqlsqlc.RuntimeMysqlServer, error) {
	return s.queries.ListRuntimeMySQLServers(ctx)
}

func (s *SQLCStore) UpsertMainMySQLServer(ctx context.Context, arg proxysqlsqlc.UpsertMainMySQLServerParams) error {
	return s.queries.UpsertMainMySQLServer(ctx, arg)
}

func (s *SQLCStore) DeleteMainMySQLServer(ctx context.Context, arg proxysqlsqlc.DeleteMainMySQLServerParams) error {
	return s.queries.DeleteMainMySQLServer(ctx, arg)
}

func (s *SQLCStore) ListMainMySQLReplicationHostgroups(ctx context.Context) ([]proxysqlsqlc.MysqlReplicationHostgroup, error) {
	return s.queries.ListMainMySQLReplicationHostgroups(ctx)
}

func (s *SQLCStore) ListRuntimeMySQLReplicationHostgroups(ctx context.Context) ([]proxysqlsqlc.RuntimeMysqlReplicationHostgroup, error) {
	return s.queries.ListRuntimeMySQLReplicationHostgroups(ctx)
}

func (s *SQLCStore) UpsertMainMySQLReplicationHostgroup(ctx context.Context, arg proxysqlsqlc.UpsertMainMySQLReplicationHostgroupParams) error {
	return s.queries.UpsertMainMySQLReplicationHostgroup(ctx, arg)
}

func (s *SQLCStore) DeleteMainMySQLReplicationHostgroup(ctx context.Context, arg proxysqlsqlc.DeleteMainMySQLReplicationHostgroupParams) error {
	return s.queries.DeleteMainMySQLReplicationHostgroup(ctx, arg)
}

func (s *SQLCStore) ListMainMySQLHostgroupAttributes(ctx context.Context) ([]proxysqlsqlc.MysqlHostgroupAttribute, error) {
	return s.queries.ListMainMySQLHostgroupAttributes(ctx)
}

func (s *SQLCStore) ListRuntimeMySQLHostgroupAttributes(ctx context.Context) ([]proxysqlsqlc.RuntimeMysqlHostgroupAttribute, error) {
	return s.queries.ListRuntimeMySQLHostgroupAttributes(ctx)
}

func (s *SQLCStore) UpsertMainMySQLHostgroupAttribute(ctx context.Context, arg proxysqlsqlc.UpsertMainMySQLHostgroupAttributeParams) error {
	return s.queries.UpsertMainMySQLHostgroupAttribute(ctx, arg)
}

func (s *SQLCStore) DeleteMainMySQLHostgroupAttribute(ctx context.Context, hostgroupID int32) error {
	return s.queries.DeleteMainMySQLHostgroupAttribute(ctx, hostgroupID)
}

func (s *SQLCStore) ListMainMySQLUsers(ctx context.Context) ([]proxysqlsqlc.MysqlUser, error) {
	return s.queries.ListMainMySQLUsers(ctx)
}

func (s *SQLCStore) ListRuntimeMySQLUsers(ctx context.Context) ([]proxysqlsqlc.RuntimeMysqlUser, error) {
	return s.queries.ListRuntimeMySQLUsers(ctx)
}

func (s *SQLCStore) UpsertMainMySQLUser(ctx context.Context, arg proxysqlsqlc.UpsertMainMySQLUserParams) error {
	return s.queries.UpsertMainMySQLUser(ctx, arg)
}

func (s *SQLCStore) DeleteMainMySQLUser(ctx context.Context, arg proxysqlsqlc.DeleteMainMySQLUserParams) error {
	return s.queries.DeleteMainMySQLUser(ctx, arg)
}

func (s *SQLCStore) ListMainMySQLQueryRules(ctx context.Context) ([]proxysqlsqlc.MysqlQueryRule, error) {
	return s.queries.ListMainMySQLQueryRules(ctx)
}

func (s *SQLCStore) ListRuntimeMySQLQueryRules(ctx context.Context) ([]proxysqlsqlc.RuntimeMysqlQueryRule, error) {
	return s.queries.ListRuntimeMySQLQueryRules(ctx)
}

func (s *SQLCStore) UpsertMainMySQLQueryRule(ctx context.Context, arg proxysqlsqlc.UpsertMainMySQLQueryRuleParams) error {
	return s.queries.UpsertMainMySQLQueryRule(ctx, arg)
}

func (s *SQLCStore) DeleteMainMySQLQueryRule(ctx context.Context, ruleID int32) error {
	return s.queries.DeleteMainMySQLQueryRule(ctx, ruleID)
}
