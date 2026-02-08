package consul

import (
	"errors"
	"testing"

	consulapi "github.com/hashicorp/consul/api"
	"github.com/rs/zerolog"
)

type fakeRegistry struct {
	checks map[string]*consulapi.AgentCheck
	err    error
}

func (f *fakeRegistry) ServiceRegister(_ *consulapi.AgentServiceRegistration) error {
	return nil
}

func (f *fakeRegistry) ServiceDeregister(_ string) error {
	return nil
}

func (f *fakeRegistry) Checks() (map[string]*consulapi.AgentCheck, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.checks, nil
}

func TestIsLocalNodeInMaintenanceTrueWhenNodeMaintenanceCritical(t *testing.T) {
	t.Parallel()

	client := &Client{
		cfg: Config{Address: "127.0.0.1:8500", Token: "test-token"},
		registry: &fakeRegistry{checks: map[string]*consulapi.AgentCheck{
			"_node_maintenance": {
				CheckID: "_node_maintenance",
				Name:    "Node Maintenance Mode",
				Status:  consulapi.HealthCritical,
			},
		}},
		logger: zerolog.Nop(),
	}

	inMaintenance, err := client.IsLocalNodeInMaintenance()
	if err != nil {
		t.Fatalf("check local maintenance: %v", err)
	}
	if !inMaintenance {
		t.Fatal("expected local node to be in maintenance")
	}
}

func TestIsLocalNodeInMaintenanceFalseWhenNodeMaintenancePassing(t *testing.T) {
	t.Parallel()

	client := &Client{
		cfg: Config{Address: "127.0.0.1:8500", Token: "test-token"},
		registry: &fakeRegistry{checks: map[string]*consulapi.AgentCheck{
			"_node_maintenance": {
				CheckID: "_node_maintenance",
				Name:    "Node Maintenance Mode",
				Status:  consulapi.HealthPassing,
			},
		}},
		logger: zerolog.Nop(),
	}

	inMaintenance, err := client.IsLocalNodeInMaintenance()
	if err != nil {
		t.Fatalf("check local maintenance: %v", err)
	}
	if inMaintenance {
		t.Fatal("expected local node to not be in maintenance")
	}
}

func TestIsLocalNodeInMaintenanceReturnsErrorWhenChecksFail(t *testing.T) {
	t.Parallel()

	client := &Client{
		cfg:      Config{Address: "127.0.0.1:8500", Token: "test-token"},
		registry: &fakeRegistry{err: errors.New("checks failed")},
		logger:   zerolog.Nop(),
	}

	_, err := client.IsLocalNodeInMaintenance()
	if err == nil {
		t.Fatal("expected error")
	}
}
