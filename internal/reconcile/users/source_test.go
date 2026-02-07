package users

import (
	"testing"
	"time"

	"github.com/joshdurbin/proxysql-agent/internal/config"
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
	cfg.UserSync.RetentionTTL = 24 * time.Hour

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
