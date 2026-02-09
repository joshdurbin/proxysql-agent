package servers

import (
	"testing"
	"time"

	proxysqlsqlc "github.com/joshdurbin/proxysql-agent/internal/proxysql/sqlc"
	"github.com/rs/zerolog"
)

func TestApplyDisappearancePolicyGraceThenDelete(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 2, 7, 12, 0, 0, 0, time.UTC)
	now := start

	reconciler := &Reconciler{
		cfg: Config{
			DisappearanceTTL: 10 * time.Minute,
		},
		now:          func() time.Time { return now },
		logger:       zerolog.Nop(),
		missingSince: make(map[serverKey]time.Time),
	}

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
		},
	}
	desired := DesiredState{
		Servers: []proxysqlsqlc.UpsertMainMySQLServerParams{},
	}

	withinGrace := reconciler.applyDisappearancePolicy(current, desired)
	if got, want := len(withinGrace.Servers), 1; got != want {
		t.Fatalf("within grace server count mismatch: got %d want %d", got, want)
	}
	if got, want := withinGrace.Servers[0].Status, "OFFLINE_SOFT"; got != want {
		t.Fatalf("within grace status mismatch: got %q want %q", got, want)
	}

	now = start.Add(11 * time.Minute)
	afterGrace := reconciler.applyDisappearancePolicy(current, desired)
	if got, want := len(afterGrace.Servers), 0; got != want {
		t.Fatalf("after grace server count mismatch: got %d want %d", got, want)
	}
}

func TestApplyDisappearancePolicyClearsMissingOnReappearance(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 2, 7, 12, 0, 0, 0, time.UTC)
	now := start

	reconciler := &Reconciler{
		cfg: Config{
			DisappearanceTTL: 10 * time.Minute,
		},
		now:          func() time.Time { return now },
		logger:       zerolog.Nop(),
		missingSince: make(map[serverKey]time.Time),
	}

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
		},
	}
	missingDesired := DesiredState{
		Servers: []proxysqlsqlc.UpsertMainMySQLServerParams{},
	}

	_ = reconciler.applyDisappearancePolicy(current, missingDesired)
	if got, want := len(reconciler.missingSince), 1; got != want {
		t.Fatalf("expected one missing entry, got %d", got)
	}

	restoredDesired := DesiredState{
		Servers: []proxysqlsqlc.UpsertMainMySQLServerParams{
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
		},
	}

	now = start.Add(2 * time.Minute)
	result := reconciler.applyDisappearancePolicy(current, restoredDesired)
	if got, want := len(result.Servers), 1; got != want {
		t.Fatalf("restored desired server count mismatch: got %d want %d", got, want)
	}
	if got, want := len(reconciler.missingSince), 0; got != want {
		t.Fatalf("expected missing map to clear, got %d", got)
	}
}

func TestApplyRuntimeRolePoliciesRebalancesWriterAndReaderRows(t *testing.T) {
	t.Parallel()

	reconciler := &Reconciler{
		logger: zerolog.Nop(),
	}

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
				Hostname:          "10.0.0.2",
				Port:              3306,
				Status:            "ONLINE",
				Weight:            120,
				MaxConnections:    300,
				MaxReplicationLag: 5,
				UseSsl:            0,
				Comment:           "db-b-services",
			},
			{
				HostgroupID:       2,
				Hostname:          "10.0.0.3",
				Port:              3306,
				Status:            "ONLINE",
				Weight:            80,
				MaxConnections:    300,
				MaxReplicationLag: 5,
				UseSsl:            0,
				Comment:           "db-c-services",
			},
		},
		RuntimeServers: []proxysqlsqlc.RuntimeMysqlServer{
			{
				HostgroupID:       1,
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
				Hostname:          "10.0.0.2",
				Port:              3306,
				Status:            "ONLINE",
				Weight:            120,
				MaxConnections:    300,
				MaxReplicationLag: 5,
				UseSsl:            0,
				Comment:           "db-b-services",
			},
			{
				HostgroupID:       2,
				Hostname:          "10.0.0.3",
				Port:              3306,
				Status:            "ONLINE",
				Weight:            80,
				MaxConnections:    300,
				MaxReplicationLag: 5,
				UseSsl:            0,
				Comment:           "db-c-services",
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
				Weight:            100,
				MaxConnections:    300,
				MaxReplicationLag: 5,
				UseSsl:            0,
				Comment:           "db-a-services",
			},
			{
				HostgroupID:       2,
				Hostname:          "10.0.0.2",
				Port:              3306,
				Status:            "ONLINE",
				Weight:            120,
				MaxConnections:    300,
				MaxReplicationLag: 5,
				UseSsl:            0,
				Comment:           "db-b-services",
			},
			{
				HostgroupID:       2,
				Hostname:          "10.0.0.3",
				Port:              3306,
				Status:            "ONLINE",
				Weight:            80,
				MaxConnections:    300,
				MaxReplicationLag: 5,
				UseSsl:            0,
				Comment:           "db-c-services",
			},
		},
		ReplicationHostgroups: []proxysqlsqlc.UpsertMainMySQLReplicationHostgroupParams{
			{
				WriterHostgroup: 1,
				ReaderHostgroup: 2,
			},
		},
		RolePolicies: map[replicationHostgroupKey]RolePolicy{
			{
				WriterHostgroup: 1,
				ReaderHostgroup: 2,
			}: {
				WriterWeight:            1,
				ReaderWeight:            1000000,
				WriterMaxReplicationLag: 0,
				ReaderMaxReplicationLag: 300,
			},
		},
	}

	result := reconciler.applyRuntimeRolePolicies(current, desired)
	if got, want := len(result.Servers), 4; got != want {
		t.Fatalf("server count mismatch: got %d want %d", got, want)
	}

	byKey := make(map[serverKey]proxysqlsqlc.UpsertMainMySQLServerParams, len(result.Servers))
	for _, row := range result.Servers {
		byKey[serverKey{HostgroupID: row.HostgroupID, Hostname: row.Hostname, Port: row.Port}] = row
	}

	writerRow, ok := byKey[serverKey{HostgroupID: 1, Hostname: "10.0.0.1", Port: 3306}]
	if !ok {
		t.Fatal("expected writer hostgroup row to be materialized from runtime")
	}
	if got, want := writerRow.Weight, int32(1); got != want {
		t.Fatalf("writer row weight mismatch: got %d want %d", got, want)
	}
	if got, want := writerRow.MaxReplicationLag, int32(0); got != want {
		t.Fatalf("writer row max_replication_lag mismatch: got %d want %d", got, want)
	}

	activeReaderRow := byKey[serverKey{HostgroupID: 2, Hostname: "10.0.0.1", Port: 3306}]
	if got, want := activeReaderRow.Weight, int32(1); got != want {
		t.Fatalf("active reader row weight mismatch: got %d want %d", got, want)
	}
	if got, want := activeReaderRow.MaxReplicationLag, int32(0); got != want {
		t.Fatalf("active reader row max_replication_lag mismatch: got %d want %d", got, want)
	}

	replicaReaderRow := byKey[serverKey{HostgroupID: 2, Hostname: "10.0.0.2", Port: 3306}]
	if got, want := replicaReaderRow.Weight, int32(1000000); got != want {
		t.Fatalf("replica row weight mismatch: got %d want %d", got, want)
	}
	if got, want := replicaReaderRow.MaxReplicationLag, int32(300); got != want {
		t.Fatalf("replica row max_replication_lag mismatch: got %d want %d", got, want)
	}
}

func TestApplyRuntimeRolePoliciesNoopWithoutPolicies(t *testing.T) {
	t.Parallel()

	reconciler := &Reconciler{
		logger: zerolog.Nop(),
	}
	desired := DesiredState{
		Servers: []proxysqlsqlc.UpsertMainMySQLServerParams{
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
		},
	}
	current := CurrentState{
		RuntimeServers: []proxysqlsqlc.RuntimeMysqlServer{
			{
				HostgroupID:       1,
				Hostname:          "10.0.0.1",
				Port:              3306,
				Status:            "ONLINE",
				Weight:            1,
				MaxConnections:    300,
				MaxReplicationLag: 0,
				UseSsl:            0,
				Comment:           "db-a-services",
			},
		},
	}

	result := reconciler.applyRuntimeRolePolicies(current, desired)
	if got, want := len(result.Servers), 1; got != want {
		t.Fatalf("server count mismatch: got %d want %d", got, want)
	}
	if got, want := result.Servers[0].Weight, int32(100); got != want {
		t.Fatalf("weight changed unexpectedly: got %d want %d", got, want)
	}
}

func TestApplyRuntimeRolePoliciesSeedsWriterRowsWhenRuntimeWriterMissing(t *testing.T) {
	t.Parallel()

	reconciler := &Reconciler{
		logger: zerolog.Nop(),
	}

	current := CurrentState{
		RuntimeServers: []proxysqlsqlc.RuntimeMysqlServer{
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
				Hostname:          "10.0.0.2",
				Port:              3306,
				Status:            "ONLINE",
				Weight:            100,
				MaxConnections:    300,
				MaxReplicationLag: 5,
				UseSsl:            0,
				Comment:           "db-b-services",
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
				Weight:            100,
				MaxConnections:    300,
				MaxReplicationLag: 5,
				UseSsl:            0,
				Comment:           "db-a-services",
			},
			{
				HostgroupID:       2,
				Hostname:          "10.0.0.2",
				Port:              3306,
				Status:            "ONLINE",
				Weight:            100,
				MaxConnections:    300,
				MaxReplicationLag: 5,
				UseSsl:            0,
				Comment:           "db-b-services",
			},
		},
		ReplicationHostgroups: []proxysqlsqlc.UpsertMainMySQLReplicationHostgroupParams{
			{
				WriterHostgroup: 1,
				ReaderHostgroup: 2,
			},
		},
		RolePolicies: map[replicationHostgroupKey]RolePolicy{
			{
				WriterHostgroup: 1,
				ReaderHostgroup: 2,
			}: {
				WriterWeight:            1,
				ReaderWeight:            1000000,
				WriterMaxReplicationLag: 0,
				ReaderMaxReplicationLag: 300,
			},
		},
	}

	result := reconciler.applyRuntimeRolePolicies(current, desired)
	byKey := make(map[serverKey]proxysqlsqlc.UpsertMainMySQLServerParams, len(result.Servers))
	for _, row := range result.Servers {
		byKey[serverKey{HostgroupID: row.HostgroupID, Hostname: row.Hostname, Port: row.Port}] = row
	}

	if got, want := len(result.Servers), 4; got != want {
		t.Fatalf("server count mismatch: got %d want %d", got, want)
	}

	writerA, ok := byKey[serverKey{HostgroupID: 1, Hostname: "10.0.0.1", Port: 3306}]
	if !ok {
		t.Fatal("expected seeded writer row for node 10.0.0.1")
	}
	if got, want := writerA.Weight, int32(1); got != want {
		t.Fatalf("writer weight mismatch for node 10.0.0.1: got %d want %d", got, want)
	}
	if got, want := writerA.MaxReplicationLag, int32(0); got != want {
		t.Fatalf("writer max_replication_lag mismatch for node 10.0.0.1: got %d want %d", got, want)
	}

	writerB, ok := byKey[serverKey{HostgroupID: 1, Hostname: "10.0.0.2", Port: 3306}]
	if !ok {
		t.Fatal("expected seeded writer row for node 10.0.0.2")
	}
	if got, want := writerB.Weight, int32(1); got != want {
		t.Fatalf("writer weight mismatch for node 10.0.0.2: got %d want %d", got, want)
	}
	if got, want := writerB.MaxReplicationLag, int32(0); got != want {
		t.Fatalf("writer max_replication_lag mismatch for node 10.0.0.2: got %d want %d", got, want)
	}
}
