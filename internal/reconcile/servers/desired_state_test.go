package servers

import (
	"strings"
	"testing"

	"github.com/joshdurbin/proxysql-agent/internal/config"
	consulwatch "github.com/joshdurbin/proxysql-agent/internal/consul"
)

func TestBuildDesiredState(t *testing.T) {
	t.Parallel()

	proliferation := config.HostgroupProliferationConfig{
		Pools: []config.HostgroupPoolConfig{
			{
				Name:             "services",
				WriterHostgroup:  1,
				ReaderHostgroup:  2,
				MaxConnections:   300,
				RoleRebalance:    true,
				WriterWeight:     1,
				ReaderWeight:     1000000,
				WriterMaxReplLag: 0,
				ReaderMaxReplLag: 300,
			},
			{
				Name:            "storeuser_rg1",
				WriterHostgroup: 5,
				ReaderHostgroup: 6,
				MaxConnections:  300,
				InitConnect:     "SET RESOURCE GROUP rg1;",
			},
		},
	}

	nodes := []consulwatch.ServiceNode{
		{
			NodeName: "db-a",
			Address:  "10.0.0.1",
			Port:     3306,
			Metadata: consulwatch.DBServiceMetadata{
				Cluster:           "db-store-1",
				Weight:            100,
				MaxConnections:    300,
				MaxReplicationLag: 5,
				CheckType:         "read_only",
				MaxWritersInGroup: 2,
			},
		},
		{
			NodeName: "db-b",
			Address:  "10.0.0.2",
			Port:     3306,
			Metadata: consulwatch.DBServiceMetadata{
				Cluster:           "db-store-1",
				Weight:            120,
				MaxConnections:    400,
				MaxReplicationLag: 4,
				CheckType:         "read_only",
			},
		},
		{
			NodeName: "db-c",
			Address:  "10.0.0.3",
			Port:     3306,
			Metadata: consulwatch.DBServiceMetadata{
				Cluster:         "db-store-1",
				Weight:          80,
				MaxConnections:  200,
				MaintenanceMode: true,
			},
		},
	}

	desired, err := BuildDesiredState("db-store-1", nodes, proliferation)
	if err != nil {
		t.Fatalf("build desired state: %v", err)
	}

	if got, want := len(desired.Servers), 6; got != want {
		t.Fatalf("server count mismatch: got %d want %d", got, want)
	}
	if got, want := len(desired.ReplicationHostgroups), 2; got != want {
		t.Fatalf("replication hostgroup count mismatch: got %d want %d", got, want)
	}
	if got, want := len(desired.HostgroupAttributes), 3; got != want {
		t.Fatalf("hostgroup attribute count mismatch: got %d want %d", got, want)
	}
	if got, want := len(desired.RolePolicies), 1; got != want {
		t.Fatalf("role policy count mismatch: got %d want %d", got, want)
	}
	policy, ok := desired.RolePolicies[replicationHostgroupKey{WriterHostgroup: 1, ReaderHostgroup: 2}]
	if !ok {
		t.Fatal("expected role policy for services hostgroup pair")
	}
	if got, want := policy.ReaderWeight, int32(1000000); got != want {
		t.Fatalf("reader weight mismatch: got %d want %d", got, want)
	}
	if got, want := policy.ReaderMaxReplicationLag, int32(300); got != want {
		t.Fatalf("reader max replication lag mismatch: got %d want %d", got, want)
	}

	if got, want := desired.ReplicationHostgroups[0].CheckType, "read_only"; got != want {
		t.Fatalf("check_type mismatch: got %q want %q", got, want)
	}

	foundRG1Reader := false
	foundServicesWriterAttr := false
	for _, row := range desired.HostgroupAttributes {
		if row.HostgroupID == 6 && row.InitConnect.Valid && strings.Contains(row.InitConnect.String, "RESOURCE GROUP rg1") {
			foundRG1Reader = true
		}
		if row.HostgroupID == 1 && row.MaxNumOnlineServers.Valid && row.MaxNumOnlineServers.Int32 == 2 {
			foundServicesWriterAttr = true
		}
	}
	if !foundRG1Reader {
		t.Fatal("expected reader hostgroup attribute with init_connect for rg1 pool")
	}
	if !foundServicesWriterAttr {
		t.Fatal("expected services writer hostgroup max_num_online_servers=2 derived from max_writers_in_group metadata")
	}

	maintenanceRows := 0
	lagByHost := map[string]int32{
		"10.0.0.1": 5,
		"10.0.0.2": 4,
		"10.0.0.3": 0,
	}
	for _, row := range desired.Servers {
		if row.Hostname == "10.0.0.3" && row.Status == "OFFLINE_SOFT" {
			maintenanceRows++
		}
		expectedLag, ok := lagByHost[row.Hostname]
		if !ok {
			t.Fatalf("unexpected server row hostname: %s", row.Hostname)
		}
		if row.MaxReplicationLag != expectedLag {
			t.Fatalf("max_replication_lag mismatch for %s: got %d want %d", row.Hostname, row.MaxReplicationLag, expectedLag)
		}
	}
	if maintenanceRows != 2 {
		t.Fatalf("expected maintenance node to be OFFLINE_SOFT in each pool, got %d rows", maintenanceRows)
	}
}

func TestBuildDesiredStateAllowsNoActiveNodes(t *testing.T) {
	t.Parallel()

	proliferation := config.HostgroupProliferationConfig{
		Pools: []config.HostgroupPoolConfig{
			{Name: "services", WriterHostgroup: 1, ReaderHostgroup: 2, MaxConnections: 100},
		},
	}
	nodes := []consulwatch.ServiceNode{
		{
			NodeName: "db-a",
			Address:  "10.0.0.1",
			Port:     3306,
			Metadata: consulwatch.DBServiceMetadata{
				Cluster: "db-store-2",
			},
		},
	}

	desired, err := BuildDesiredState("db-store-1", nodes, proliferation)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got, want := len(desired.Servers), 0; got != want {
		t.Fatalf("expected zero desired servers, got %d", got)
	}
	if got, want := len(desired.ReplicationHostgroups), 1; got != want {
		t.Fatalf("expected one replication hostgroup, got %d", got)
	}
}

func TestBuildDesiredStateWithPeerCountScalesConnections(t *testing.T) {
	t.Parallel()

	proliferation := config.HostgroupProliferationConfig{
		Pools: []config.HostgroupPoolConfig{
			{Name: "services", WriterHostgroup: 1, ReaderHostgroup: 2, MaxConnections: 100},
		},
	}
	nodes := []consulwatch.ServiceNode{
		{
			NodeName: "db-a",
			Address:  "10.0.0.1",
			Port:     3306,
			Metadata: consulwatch.DBServiceMetadata{
				Cluster:        "db-store-1",
				Weight:         100,
				MaxConnections: 100,
			},
		},
	}

	desired, err := BuildDesiredStateWithPeerCount("db-store-1", nodes, proliferation, 3)
	if err != nil {
		t.Fatalf("build desired with peers: %v", err)
	}
	if got, want := len(desired.Servers), 1; got != want {
		t.Fatalf("server count mismatch: got %d want %d", got, want)
	}
	if got, want := desired.Servers[0].MaxConnections, int32(33); got != want {
		t.Fatalf("scaled max_connections mismatch: got %d want %d", got, want)
	}

	desired, err = BuildDesiredStateWithPeerCount("db-store-1", nodes, proliferation, 2)
	if err != nil {
		t.Fatalf("build desired with peers=2: %v", err)
	}
	if got, want := desired.Servers[0].MaxConnections, int32(50); got != want {
		t.Fatalf("scaled max_connections mismatch for peers=2: got %d want %d", got, want)
	}
}
