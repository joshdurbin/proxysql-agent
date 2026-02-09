package users

import (
	"context"
	"testing"
	"time"

	"github.com/joshdurbin/proxysql-agent/internal/config"
	"github.com/joshdurbin/proxysql-agent/internal/mysqlsource"
	"github.com/rs/zerolog"
)

func TestBuildPolicyResolve(t *testing.T) {
	t.Parallel()

	cfg := config.Default(config.ModeAgent)
	cfg.ClusterName = "db-store-1"
	cfg.LBHostgroupMapping.ReadWrite = 1
	cfg.FrontendLimits.DefaultMaxConnections = 300
	cfg.FrontendLimits.RegexRules = []config.FrontendRegexRuleConfig{
		{
			Pattern:          "^svc_.*$",
			MaxConnections:   800,
			DefaultHostgroup: 9,
		},
	}
	cfg.HostgroupProliferation.Pools = []config.HostgroupPoolConfig{
		{
			Name:            "services",
			WriterHostgroup: 1,
			ReaderHostgroup: 2,
			MaxConnections:  300,
		},
		{
			Name:             "storeuser",
			WriterHostgroup:  3,
			ReaderHostgroup:  4,
			MaxConnections:   5000,
			Usernames:        []string{"storeuser"},
			UsernamePatterns: []string{"^storeuser_.*$"},
		},
	}
	policy, err := BuildPolicy(cfg)
	if err != nil {
		t.Fatalf("build policy: %v", err)
	}

	hg, maxConn := policy.Resolve("storeuser")
	if got, want := hg, int32(3); got != want {
		t.Fatalf("explicit pool hostgroup mismatch: got %d want %d", got, want)
	}
	if got, want := maxConn, int32(5000); got != want {
		t.Fatalf("explicit pool max_conn mismatch: got %d want %d", got, want)
	}

	hg, maxConn = policy.Resolve("storeuser_rg1")
	if got, want := hg, int32(3); got != want {
		t.Fatalf("pool pattern hostgroup mismatch: got %d want %d", got, want)
	}
	if got, want := maxConn, int32(5000); got != want {
		t.Fatalf("pool pattern max_conn mismatch: got %d want %d", got, want)
	}

	hg, maxConn = policy.Resolve("svc_order")
	if got, want := hg, int32(9); got != want {
		t.Fatalf("frontend regex hostgroup mismatch: got %d want %d", got, want)
	}
	if got, want := maxConn, int32(800); got != want {
		t.Fatalf("frontend regex max_conn mismatch: got %d want %d", got, want)
	}

	hg, maxConn = policy.Resolve("unknown_user")
	if got, want := hg, int32(1); got != want {
		t.Fatalf("default hostgroup mismatch: got %d want %d", got, want)
	}
	if got, want := maxConn, int32(300); got != want {
		t.Fatalf("default max_conn mismatch: got %d want %d", got, want)
	}
}

func TestPrioritizeWriterNodesOrdersWriterThenUnknownThenReaders(t *testing.T) {
	t.Parallel()

	source := &MySQLSource{
		dsnTemplate:      "agent:pass@tcp(%s:%d)/mysql",
		operationTimeout: 2 * time.Second,
		logger:           zerolog.Nop(),
	}
	source.writerProbe = func(_ context.Context, node mysqlsource.Node) (bool, error) {
		switch node.Name {
		case "writer":
			return true, nil
		case "reader":
			return false, nil
		default:
			return false, context.DeadlineExceeded
		}
	}

	nodes := []mysqlsource.Node{
		{Name: "reader", Address: "10.0.0.2", Port: 3306},
		{Name: "unknown", Address: "10.0.0.3", Port: 3306},
		{Name: "writer", Address: "10.0.0.1", Port: 3306},
	}

	ordered := source.prioritizeWriterNodes(context.Background(), nodes)
	if got, want := len(ordered), 3; got != want {
		t.Fatalf("ordered node count mismatch: got %d want %d", got, want)
	}

	if got, want := ordered[0].Name, "writer"; got != want {
		t.Fatalf("first node mismatch: got %q want %q", got, want)
	}
	if got, want := ordered[1].Name, "unknown"; got != want {
		t.Fatalf("second node mismatch: got %q want %q", got, want)
	}
	if got, want := ordered[2].Name, "reader"; got != want {
		t.Fatalf("third node mismatch: got %q want %q", got, want)
	}
}

func TestHostPriorityPrefersSpecificHostsOverWildcards(t *testing.T) {
	t.Parallel()

	if got := hostPriority("10.0.0.10"); got != 0 {
		t.Fatalf("expected specific host priority 0, got %d", got)
	}
	if got := hostPriority("localhost"); got <= 0 {
		t.Fatalf("expected localhost to be lower-priority than specific hosts, got %d", got)
	}
	if got := hostPriority("%"); got <= hostPriority("localhost") {
		t.Fatalf("expected wildcard %% to be lower-priority than localhost, got %d", got)
	}
	if got := hostPriority("10.0.%"); got <= hostPriority("localhost") {
		t.Fatalf("expected wildcard host pattern to be lower-priority than localhost, got %d", got)
	}
}
