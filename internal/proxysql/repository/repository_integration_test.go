//go:build integration

package repository

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

func TestSQLCStore_ListMainAndRuntimeTables(t *testing.T) {
	t.Parallel()

	dsn := os.Getenv("PROXYSQL_AGENT_TEST_ADMIN_DSN")
	if dsn == "" {
		t.Skip("PROXYSQL_AGENT_TEST_ADMIN_DSN is not set")
	}

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("ping db: %v", err)
	}

	store := NewSQLCStore(db)

	if _, err := store.ListMainMySQLServers(ctx); err != nil {
		t.Fatalf("list main mysql_servers: %v", err)
	}
	if _, err := store.ListRuntimeMySQLServers(ctx); err != nil {
		t.Fatalf("list runtime mysql_servers: %v", err)
	}
	if _, err := store.ListMainMySQLUsers(ctx); err != nil {
		t.Fatalf("list main mysql_users: %v", err)
	}
	if _, err := store.ListRuntimeMySQLUsers(ctx); err != nil {
		t.Fatalf("list runtime mysql_users: %v", err)
	}
	if _, err := store.ListMainMySQLReplicationHostgroups(ctx); err != nil {
		t.Fatalf("list main mysql_replication_hostgroups: %v", err)
	}
	if _, err := store.ListRuntimeMySQLReplicationHostgroups(ctx); err != nil {
		t.Fatalf("list runtime mysql_replication_hostgroups: %v", err)
	}
	if _, err := store.ListMainMySQLHostgroupAttributes(ctx); err != nil {
		t.Fatalf("list main mysql_hostgroup_attributes: %v", err)
	}
	if _, err := store.ListRuntimeMySQLHostgroupAttributes(ctx); err != nil {
		t.Fatalf("list runtime mysql_hostgroup_attributes: %v", err)
	}
	if _, err := store.ListMainMySQLQueryRules(ctx); err != nil {
		t.Fatalf("list main mysql_query_rules: %v", err)
	}
	if _, err := store.ListRuntimeMySQLQueryRules(ctx); err != nil {
		t.Fatalf("list runtime mysql_query_rules: %v", err)
	}
}
