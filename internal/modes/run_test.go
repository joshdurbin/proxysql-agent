package modes

import (
	"testing"
	"time"

	"github.com/joshdurbin/proxysql-agent/internal/config"
	consulwatch "github.com/joshdurbin/proxysql-agent/internal/consul"
)

func TestBuildAgentServiceRegistrationDefaults(t *testing.T) {
	t.Parallel()

	cfg := config.Default(config.ModeAgent)
	cfg.ClusterName = "db-store-1"
	cfg.UpstreamService = "db-store-1"
	cfg.HTTPAddr = ":18080"
	cfg.Consul.AgentServiceAddress = "10.0.0.10"
	cfg.Consul.AgentServiceID = "proxysql-agent-1"

	reg, err := buildAgentServiceRegistration(cfg)
	if err != nil {
		t.Fatalf("build registration: %v", err)
	}
	if got, want := reg.ServiceName, "proxysql-agent"; got != want {
		t.Fatalf("service name mismatch: got %q want %q", got, want)
	}
	if got, want := reg.ServiceID, "proxysql-agent-1"; got != want {
		t.Fatalf("service id mismatch: got %q want %q", got, want)
	}
	if got, want := reg.Port, 18080; got != want {
		t.Fatalf("service port mismatch: got %d want %d", got, want)
	}
	if got, want := reg.PrometheusPath, "/metrics"; got != want {
		t.Fatalf("prometheus path mismatch: got %q want %q", got, want)
	}
}

func TestCountActivePeers(t *testing.T) {
	t.Parallel()

	nodes := []consulwatch.AgentServiceNode{
		{
			Address: "10.0.0.10",
			Port:    8080,
			Metadata: consulwatch.AgentServiceMetadata{
				Cluster:         "db-store-1",
				MaintenanceMode: false,
			},
		},
		{
			Address: "10.0.0.11",
			Port:    8080,
			Metadata: consulwatch.AgentServiceMetadata{
				Cluster:         "db-store-1",
				MaintenanceMode: true,
			},
		},
		{
			Address: "10.0.0.12",
			Port:    8080,
			Metadata: consulwatch.AgentServiceMetadata{
				Cluster:         "other-cluster",
				MaintenanceMode: false,
			},
		},
	}

	if got, want := countActivePeers("db-store-1", nodes), 1; got != want {
		t.Fatalf("active peer count mismatch: got %d want %d", got, want)
	}
	if got, want := countActivePeers("db-store-1", nil), 1; got != want {
		t.Fatalf("empty active peer fallback mismatch: got %d want %d", got, want)
	}
}

func TestProbeStateFailsWhenLocalConsulMaintenanceEnforced(t *testing.T) {
	t.Parallel()

	provider := &probeProvider{
		mode:                         config.ModeAgent,
		started:                      time.Now().UTC().Add(-10 * time.Second),
		sqlConfigured:                false,
		requireSQL:                   false,
		failOnLocalConsulMaintenance: true,
		queryProbeResults:            map[string]queryProbeResult{},
	}
	provider.RecordLocalConsulMaintenance(true, time.Now().UTC(), nil)

	state := provider.ProbeState()
	if state.Healthy {
		t.Fatal("expected unhealthy state when local consul maintenance is active")
	}
	if state.Ready {
		t.Fatal("expected unready state when local consul maintenance is active")
	}
}

func TestClusterTopologyKVPrefix(t *testing.T) {
	t.Parallel()

	if got, want := clusterTopologyKVPrefix("mysql/source", "db-store-1"), "mysql/source/db-store-1"; got != want {
		t.Fatalf("prefix mismatch: got %q want %q", got, want)
	}
	if got := clusterTopologyKVPrefix("/mysql/source/", "/db-store-1/"); got != "mysql/source/db-store-1" {
		t.Fatalf("normalized prefix mismatch: got %q", got)
	}
	if got := clusterTopologyKVPrefix("", "db-store-1"); got != "" {
		t.Fatalf("expected empty prefix when base is empty, got %q", got)
	}
}
