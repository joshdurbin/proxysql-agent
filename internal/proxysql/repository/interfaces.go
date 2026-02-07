package repository

import (
	"context"

	proxysqlsqlc "github.com/joshdurbin/proxysql-agent/internal/proxysql/sqlc"
)

// MySQLServersStore manages mysql_servers reads/writes in main and runtime layers.
type MySQLServersStore interface {
	ListMainMySQLServers(ctx context.Context) ([]proxysqlsqlc.MysqlServer, error)
	ListRuntimeMySQLServers(ctx context.Context) ([]proxysqlsqlc.RuntimeMysqlServer, error)
	UpsertMainMySQLServer(ctx context.Context, arg proxysqlsqlc.UpsertMainMySQLServerParams) error
	DeleteMainMySQLServer(ctx context.Context, arg proxysqlsqlc.DeleteMainMySQLServerParams) error
}

// MySQLReplicationHostgroupsStore manages mysql_replication_hostgroups state.
type MySQLReplicationHostgroupsStore interface {
	ListMainMySQLReplicationHostgroups(ctx context.Context) ([]proxysqlsqlc.MysqlReplicationHostgroup, error)
	ListRuntimeMySQLReplicationHostgroups(ctx context.Context) ([]proxysqlsqlc.RuntimeMysqlReplicationHostgroup, error)
	UpsertMainMySQLReplicationHostgroup(ctx context.Context, arg proxysqlsqlc.UpsertMainMySQLReplicationHostgroupParams) error
	DeleteMainMySQLReplicationHostgroup(ctx context.Context, arg proxysqlsqlc.DeleteMainMySQLReplicationHostgroupParams) error
}

// MySQLHostgroupAttributesStore manages mysql_hostgroup_attributes state.
type MySQLHostgroupAttributesStore interface {
	ListMainMySQLHostgroupAttributes(ctx context.Context) ([]proxysqlsqlc.MysqlHostgroupAttribute, error)
	ListRuntimeMySQLHostgroupAttributes(ctx context.Context) ([]proxysqlsqlc.RuntimeMysqlHostgroupAttribute, error)
	UpsertMainMySQLHostgroupAttribute(ctx context.Context, arg proxysqlsqlc.UpsertMainMySQLHostgroupAttributeParams) error
	DeleteMainMySQLHostgroupAttribute(ctx context.Context, hostgroupID int32) error
}

// MySQLUsersStore manages mysql_users state.
type MySQLUsersStore interface {
	ListMainMySQLUsers(ctx context.Context) ([]proxysqlsqlc.MysqlUser, error)
	ListRuntimeMySQLUsers(ctx context.Context) ([]proxysqlsqlc.RuntimeMysqlUser, error)
	UpsertMainMySQLUser(ctx context.Context, arg proxysqlsqlc.UpsertMainMySQLUserParams) error
	DeleteMainMySQLUser(ctx context.Context, arg proxysqlsqlc.DeleteMainMySQLUserParams) error
}

// MySQLQueryRulesStore manages mysql_query_rules state.
type MySQLQueryRulesStore interface {
	ListMainMySQLQueryRules(ctx context.Context) ([]proxysqlsqlc.MysqlQueryRule, error)
	ListRuntimeMySQLQueryRules(ctx context.Context) ([]proxysqlsqlc.RuntimeMysqlQueryRule, error)
	UpsertMainMySQLQueryRule(ctx context.Context, arg proxysqlsqlc.UpsertMainMySQLQueryRuleParams) error
	DeleteMainMySQLQueryRule(ctx context.Context, ruleID int32) error
}

// Store aggregates all sqlc-backed table repositories used by reconciliation.
type Store interface {
	MySQLServersStore
	MySQLReplicationHostgroupsStore
	MySQLHostgroupAttributesStore
	MySQLUsersStore
	MySQLQueryRulesStore
}
