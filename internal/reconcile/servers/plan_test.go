package servers

import (
	"database/sql"
	"testing"

	"github.com/joshdurbin/proxysql-agent/internal/proxysql/promotion"
	proxysqlsqlc "github.com/joshdurbin/proxysql-agent/internal/proxysql/sqlc"
)

func TestBuildPlan(t *testing.T) {
	t.Parallel()

	current := CurrentState{
		Servers: []proxysqlsqlc.MysqlServer{
			{
				HostgroupID:       2,
				Hostname:          "10.0.0.1",
				Port:              3306,
				Status:            "ONLINE",
				Weight:            100,
				MaxConnections:    300,
				MaxReplicationLag: 5,
				UseSsl:            0,
				Comment:           "db-a-services",
			},
			{
				HostgroupID:       2,
				Hostname:          "10.0.0.99",
				Port:              3306,
				Status:            "ONLINE",
				Weight:            100,
				MaxConnections:    300,
				MaxReplicationLag: 5,
				UseSsl:            0,
				Comment:           "stale",
			},
		},
		ReplicationHostgroups: []proxysqlsqlc.MysqlReplicationHostgroup{
			{
				WriterHostgroup: 1,
				ReaderHostgroup: 2,
				CheckType:       "read_only",
				Comment:         "old-comment",
			},
		},
		HostgroupAttributes: []proxysqlsqlc.MysqlHostgroupAttribute{
			{
				HostgroupID:         1,
				MaxNumOnlineServers: sql.NullInt32{Int32: 1, Valid: true},
			},
			{
				HostgroupID: 2,
				InitConnect: sql.NullString{String: "SET A", Valid: true},
			},
		},
	}

	desired := DesiredState{
		Servers: []proxysqlsqlc.UpsertMainMySQLServerParams{
			{
				HostgroupID:       2,
				Hostname:          "10.0.0.1",
				Port:              3306,
				Status:            "ONLINE",
				Weight:            120,
				MaxConnections:    400,
				MaxReplicationLag: 5,
				UseSsl:            0,
				Comment:           "db-a-services",
			},
			{
				HostgroupID:       2,
				Hostname:          "10.0.0.2",
				Port:              3306,
				Status:            "ONLINE",
				Weight:            110,
				MaxConnections:    350,
				MaxReplicationLag: 4,
				UseSsl:            0,
				Comment:           "db-b-services",
			},
		},
		ReplicationHostgroups: []proxysqlsqlc.UpsertMainMySQLReplicationHostgroupParams{
			{
				WriterHostgroup: 1,
				ReaderHostgroup: 2,
				CheckType:       "read_only",
				Comment:         "new-comment",
			},
			{
				WriterHostgroup: 3,
				ReaderHostgroup: 4,
				CheckType:       "read_only",
				Comment:         "new-pool",
			},
		},
		HostgroupAttributes: []proxysqlsqlc.UpsertMainMySQLHostgroupAttributeParams{
			{
				HostgroupID:         1,
				MaxNumOnlineServers: sql.NullInt32{Int32: 1, Valid: true},
			},
			{
				HostgroupID: 2,
				InitConnect: sql.NullString{String: "SET B", Valid: true},
			},
			{
				HostgroupID:         3,
				MaxNumOnlineServers: sql.NullInt32{Int32: 1, Valid: true},
			},
		},
	}

	plan, summary := BuildPlan(current, desired)

	if got, want := summary.ServerUpserts, 2; got != want {
		t.Fatalf("server upserts mismatch: got %d want %d", got, want)
	}
	if got, want := summary.ServerDeletes, 1; got != want {
		t.Fatalf("server deletes mismatch: got %d want %d", got, want)
	}
	if got, want := summary.ReplicationHostgroupUpserts, 2; got != want {
		t.Fatalf("replication upserts mismatch: got %d want %d", got, want)
	}
	if got, want := summary.ReplicationHostgroupDeletes, 0; got != want {
		t.Fatalf("replication deletes mismatch: got %d want %d", got, want)
	}
	if got, want := summary.HostgroupAttributeUpserts, 2; got != want {
		t.Fatalf("hostgroup attribute upserts mismatch: got %d want %d", got, want)
	}
	if got, want := summary.HostgroupAttributeDeletes, 0; got != want {
		t.Fatalf("hostgroup attribute deletes mismatch: got %d want %d", got, want)
	}
	if got, want := len(plan.Operations), 7; got != want {
		t.Fatalf("plan operation count mismatch: got %d want %d", got, want)
	}

	moduleSeen := map[promotion.Module]bool{}
	for _, op := range plan.Operations {
		moduleSeen[op.Module] = true
	}
	if !moduleSeen[promotion.ModuleMySQLServers] {
		t.Fatal("expected mysql_servers operations")
	}
	if !moduleSeen[promotion.ModuleMySQLReplicationHostgroups] {
		t.Fatal("expected mysql_replication_hostgroups operations")
	}
	if !moduleSeen[promotion.ModuleMySQLHostgroupAttributes] {
		t.Fatal("expected mysql_hostgroup_attributes operations")
	}
}
