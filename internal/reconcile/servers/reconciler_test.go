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
