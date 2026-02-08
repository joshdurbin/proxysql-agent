package consul

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	consulapi "github.com/hashicorp/consul/api"
	"github.com/rs/zerolog"
)

type fakeBackend struct {
	mu sync.Mutex

	serviceResponses []fakeServiceResponse
	kvResponses      []fakeKVResponse
	serviceCalls     int
	kvCalls          int
}

type fakeServiceResponse struct {
	entries []*consulapi.ServiceEntry
	meta    *consulapi.QueryMeta
	err     error
}

type fakeKVResponse struct {
	pairs consulapi.KVPairs
	meta  *consulapi.QueryMeta
	err   error
}

func (f *fakeBackend) HealthService(_ string, _ *consulapi.QueryOptions) ([]*consulapi.ServiceEntry, *consulapi.QueryMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.serviceResponses) == 0 {
		return nil, &consulapi.QueryMeta{LastIndex: 0}, nil
	}
	idx := f.serviceCalls
	if idx >= len(f.serviceResponses) {
		idx = len(f.serviceResponses) - 1
	}
	f.serviceCalls++
	resp := f.serviceResponses[idx]
	return resp.entries, resp.meta, resp.err
}

func (f *fakeBackend) KVList(_ string, _ *consulapi.QueryOptions) (consulapi.KVPairs, *consulapi.QueryMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.kvResponses) == 0 {
		return nil, &consulapi.QueryMeta{LastIndex: 0}, nil
	}
	idx := f.kvCalls
	if idx >= len(f.kvResponses) {
		idx = len(f.kvResponses) - 1
	}
	f.kvCalls++
	resp := f.kvResponses[idx]
	return resp.pairs, resp.meta, resp.err
}

func TestWatchServiceEmitsOnlyOnIndexChange(t *testing.T) {
	t.Parallel()

	backend := &fakeBackend{
		serviceResponses: []fakeServiceResponse{
			{
				entries: []*consulapi.ServiceEntry{validServiceEntry("n1", "10.0.0.1")},
				meta:    &consulapi.QueryMeta{LastIndex: 10},
			},
			{
				entries: []*consulapi.ServiceEntry{validServiceEntry("n1", "10.0.0.1")},
				meta:    &consulapi.QueryMeta{LastIndex: 10},
			},
			{
				entries: []*consulapi.ServiceEntry{validServiceEntry("n2", "10.0.0.2")},
				meta:    &consulapi.QueryMeta{LastIndex: 11},
			},
		},
	}
	watcher := NewWatcher(backend, time.Millisecond, time.Millisecond, zerolog.Nop())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	changes := make(chan ServiceChange, 4)
	go watcher.WatchService(ctx, "db-store-1", WatchConfig{}, changes)

	first := readServiceChange(t, changes)
	second := readServiceChange(t, changes)
	cancel()

	if got, want := first.Index, uint64(10); got != want {
		t.Fatalf("first index mismatch: got %d want %d", got, want)
	}
	if got, want := second.Index, uint64(11); got != want {
		t.Fatalf("second index mismatch: got %d want %d", got, want)
	}
	if len(first.Nodes) != 1 || len(second.Nodes) != 1 {
		t.Fatalf("expected one node in each change, got first=%d second=%d", len(first.Nodes), len(second.Nodes))
	}

	select {
	case extra := <-changes:
		t.Fatalf("unexpected extra change at index %d", extra.Index)
	case <-time.After(20 * time.Millisecond):
	}
}

func TestWatchServiceHandlesIndexReset(t *testing.T) {
	t.Parallel()

	backend := &fakeBackend{
		serviceResponses: []fakeServiceResponse{
			{
				entries: []*consulapi.ServiceEntry{validServiceEntry("n1", "10.0.0.1")},
				meta:    &consulapi.QueryMeta{LastIndex: 30},
			},
			{
				entries: []*consulapi.ServiceEntry{validServiceEntry("n1", "10.0.0.1")},
				meta:    &consulapi.QueryMeta{LastIndex: 5},
			},
			{
				entries: []*consulapi.ServiceEntry{validServiceEntry("n2", "10.0.0.2")},
				meta:    &consulapi.QueryMeta{LastIndex: 31},
			},
		},
	}
	watcher := NewWatcher(backend, time.Millisecond, time.Millisecond, zerolog.Nop())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	changes := make(chan ServiceChange, 4)
	go watcher.WatchService(ctx, "db-store-1", WatchConfig{}, changes)

	first := readServiceChange(t, changes)
	second := readServiceChange(t, changes)
	cancel()

	if got, want := first.Index, uint64(30); got != want {
		t.Fatalf("first index mismatch: got %d want %d", got, want)
	}
	if got, want := second.Index, uint64(31); got != want {
		t.Fatalf("second index mismatch: got %d want %d", got, want)
	}
}

func TestWatchServiceCapturesMetadataIssues(t *testing.T) {
	t.Parallel()

	badEntry := validServiceEntry("n1", "10.0.0.1")
	delete(badEntry.Service.Meta, "weight")

	backend := &fakeBackend{
		serviceResponses: []fakeServiceResponse{
			{
				entries: []*consulapi.ServiceEntry{badEntry},
				meta:    &consulapi.QueryMeta{LastIndex: 1},
			},
		},
	}
	watcher := NewWatcher(backend, time.Millisecond, time.Millisecond, zerolog.Nop())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	changes := make(chan ServiceChange, 2)
	go watcher.WatchService(ctx, "db-store-1", WatchConfig{}, changes)

	change := readServiceChange(t, changes)
	cancel()

	if len(change.Nodes) != 0 {
		t.Fatalf("expected no valid nodes, got %d", len(change.Nodes))
	}
	if len(change.MetadataIssues) != 1 {
		t.Fatalf("expected one metadata issue, got %d", len(change.MetadataIssues))
	}
}

func TestWatchKVPrefixEmitsOnlyOnIndexChange(t *testing.T) {
	t.Parallel()

	backend := &fakeBackend{
		kvResponses: []fakeKVResponse{
			{
				pairs: consulapi.KVPairs{
					&consulapi.KVPair{Key: "proxysql/rules/a", Value: []byte("a"), ModifyIndex: 1},
				},
				meta: &consulapi.QueryMeta{LastIndex: 100},
			},
			{
				pairs: consulapi.KVPairs{
					&consulapi.KVPair{Key: "proxysql/rules/a", Value: []byte("a"), ModifyIndex: 1},
				},
				meta: &consulapi.QueryMeta{LastIndex: 100},
			},
			{
				pairs: consulapi.KVPairs{
					&consulapi.KVPair{Key: "proxysql/rules/a", Value: []byte("b"), ModifyIndex: 2},
				},
				meta: &consulapi.QueryMeta{LastIndex: 101},
			},
		},
	}
	watcher := NewWatcher(backend, time.Millisecond, time.Millisecond, zerolog.Nop())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	changes := make(chan KVChange, 4)
	go watcher.WatchKVPrefix(ctx, "proxysql/rules", WatchConfig{}, changes)

	first := readKVChange(t, changes)
	second := readKVChange(t, changes)
	cancel()

	if got, want := first.Index, uint64(100); got != want {
		t.Fatalf("first index mismatch: got %d want %d", got, want)
	}
	if got, want := second.Index, uint64(101); got != want {
		t.Fatalf("second index mismatch: got %d want %d", got, want)
	}
	if got, want := string(first.Pairs[0].Value), "a"; got != want {
		t.Fatalf("first value mismatch: got %q want %q", got, want)
	}
	if got, want := string(second.Pairs[0].Value), "b"; got != want {
		t.Fatalf("second value mismatch: got %q want %q", got, want)
	}
}

func TestWatchServiceRetriesAfterError(t *testing.T) {
	t.Parallel()

	backend := &fakeBackend{
		serviceResponses: []fakeServiceResponse{
			{err: errors.New("temporary failure"), meta: &consulapi.QueryMeta{LastIndex: 0}},
			{
				entries: []*consulapi.ServiceEntry{validServiceEntry("n1", "10.0.0.1")},
				meta:    &consulapi.QueryMeta{LastIndex: 1},
			},
		},
	}
	watcher := NewWatcher(backend, time.Millisecond, time.Millisecond, zerolog.Nop())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	changes := make(chan ServiceChange, 2)
	go watcher.WatchService(ctx, "db-store-1", WatchConfig{}, changes)

	change := readServiceChange(t, changes)
	cancel()

	if got, want := change.Index, uint64(1); got != want {
		t.Fatalf("index mismatch: got %d want %d", got, want)
	}
}

func TestWatchServiceIncludesMaintenanceNodes(t *testing.T) {
	t.Parallel()

	entry := validServiceEntry("n1", "10.0.0.1")
	entry.Checks = consulapi.HealthChecks{
		&consulapi.HealthCheck{
			CheckID: "_node_maintenance",
			Name:    "Node Maintenance Mode",
			Status:  consulapi.HealthCritical,
		},
	}

	backend := &fakeBackend{
		serviceResponses: []fakeServiceResponse{
			{
				entries: []*consulapi.ServiceEntry{entry},
				meta:    &consulapi.QueryMeta{LastIndex: 1},
			},
		},
	}
	watcher := NewWatcher(backend, time.Millisecond, time.Millisecond, zerolog.Nop())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	changes := make(chan ServiceChange, 2)
	go watcher.WatchService(ctx, "db-store-1", WatchConfig{}, changes)

	change := readServiceChange(t, changes)
	cancel()

	if len(change.Nodes) != 1 {
		t.Fatalf("expected one node, got %d", len(change.Nodes))
	}
	if !change.Nodes[0].Metadata.MaintenanceMode {
		t.Fatal("expected node to be marked maintenance mode")
	}
}

func TestWatchServiceSkipsFailingNonMaintenanceNodes(t *testing.T) {
	t.Parallel()

	entry := validServiceEntry("n1", "10.0.0.1")
	entry.Checks = consulapi.HealthChecks{
		&consulapi.HealthCheck{
			CheckID: "service:db-store-1",
			Name:    "Service Alive",
			Status:  consulapi.HealthCritical,
		},
	}

	backend := &fakeBackend{
		serviceResponses: []fakeServiceResponse{
			{
				entries: []*consulapi.ServiceEntry{entry},
				meta:    &consulapi.QueryMeta{LastIndex: 1},
			},
		},
	}
	watcher := NewWatcher(backend, time.Millisecond, time.Millisecond, zerolog.Nop())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	changes := make(chan ServiceChange, 2)
	go watcher.WatchService(ctx, "db-store-1", WatchConfig{}, changes)

	change := readServiceChange(t, changes)
	cancel()

	if len(change.Nodes) != 0 {
		t.Fatalf("expected no nodes, got %d", len(change.Nodes))
	}
	if len(change.MetadataIssues) != 1 {
		t.Fatalf("expected one metadata issue, got %d", len(change.MetadataIssues))
	}
}

func TestWatchAgentServiceEmitsPeerNodes(t *testing.T) {
	t.Parallel()

	backend := &fakeBackend{
		serviceResponses: []fakeServiceResponse{
			{
				entries: []*consulapi.ServiceEntry{
					validAgentServiceEntry("proxy-1", "10.1.0.1"),
					validAgentServiceEntry("proxy-2", "10.1.0.2"),
				},
				meta: &consulapi.QueryMeta{LastIndex: 1},
			},
		},
	}
	watcher := NewWatcher(backend, time.Millisecond, time.Millisecond, zerolog.Nop())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	changes := make(chan AgentServiceChange, 2)
	go watcher.WatchAgentService(ctx, "proxysql-agent", WatchConfig{}, changes)

	change := readAgentServiceChange(t, changes)
	cancel()

	if got, want := len(change.Nodes), 2; got != want {
		t.Fatalf("agent node count mismatch: got %d want %d", got, want)
	}
	if got, want := change.Nodes[0].Metadata.Cluster, "db-store-1"; got != want {
		t.Fatalf("cluster metadata mismatch: got %q want %q", got, want)
	}
}

func TestWatchAgentServiceCapturesMetadataIssues(t *testing.T) {
	t.Parallel()

	badEntry := validAgentServiceEntry("proxy-1", "10.1.0.1")
	delete(badEntry.Service.Meta, "cluster")
	delete(badEntry.Node.Meta, "cluster")

	backend := &fakeBackend{
		serviceResponses: []fakeServiceResponse{
			{
				entries: []*consulapi.ServiceEntry{badEntry},
				meta:    &consulapi.QueryMeta{LastIndex: 2},
			},
		},
	}
	watcher := NewWatcher(backend, time.Millisecond, time.Millisecond, zerolog.Nop())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	changes := make(chan AgentServiceChange, 2)
	go watcher.WatchAgentService(ctx, "proxysql-agent", WatchConfig{}, changes)

	change := readAgentServiceChange(t, changes)
	cancel()

	if got, want := len(change.Nodes), 0; got != want {
		t.Fatalf("expected zero peer nodes, got %d", got)
	}
	if got, want := len(change.MetadataIssues), 1; got != want {
		t.Fatalf("metadata issue count mismatch: got %d want %d", got, want)
	}
}

func readServiceChange(t *testing.T, ch <-chan ServiceChange) ServiceChange {
	t.Helper()
	select {
	case change := <-ch:
		return change
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for service change")
		return ServiceChange{}
	}
}

func readKVChange(t *testing.T, ch <-chan KVChange) KVChange {
	t.Helper()
	select {
	case change := <-ch:
		return change
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for kv change")
		return KVChange{}
	}
}

func readAgentServiceChange(t *testing.T, ch <-chan AgentServiceChange) AgentServiceChange {
	t.Helper()
	select {
	case change := <-ch:
		return change
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for agent service change")
		return AgentServiceChange{}
	}
}

func validServiceEntry(nodeName, address string) *consulapi.ServiceEntry {
	return &consulapi.ServiceEntry{
		Node: &consulapi.Node{
			Node:    nodeName,
			Address: address,
			Meta: map[string]string{
				"cluster": "db-store-1",
			},
		},
		Service: &consulapi.AgentService{
			ID:      "db-store-1-" + nodeName,
			Service: "db-store-1",
			Address: address,
			Port:    3306,
			Meta: map[string]string{
				"cluster":             "db-store-1",
				"weight":              "100",
				"max_connections":     "300",
				"max_replication_lag": "5",
				"check_type":          "read_only",
			},
		},
	}
}

func validAgentServiceEntry(nodeName, address string) *consulapi.ServiceEntry {
	return &consulapi.ServiceEntry{
		Node: &consulapi.Node{
			Node:    nodeName,
			Address: address,
			Meta: map[string]string{
				"cluster": "db-store-1",
			},
		},
		Service: &consulapi.AgentService{
			ID:      "proxysql-agent-" + nodeName,
			Service: "proxysql-agent",
			Address: address,
			Port:    8080,
			Tags: []string{
				"prometheus:true",
				"prometheus-port:8080",
				"prometheus-path:/metrics",
			},
			Meta: map[string]string{
				"cluster":          "db-store-1",
				"upstream_service": "db-store-1",
			},
		},
	}
}
