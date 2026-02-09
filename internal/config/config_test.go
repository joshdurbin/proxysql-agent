package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/viper"
)

func TestDefaultConfigValid(t *testing.T) {
	t.Parallel()

	cfg := Default(ModeAgent)
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config should validate: %v", err)
	}
}

func TestLoadConfigFileAndOverride(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "agent.yaml")
	content := `
cluster_name: db-store-9
upstream_service: db-store-9
http_addr: ":19090"
log_level: debug
consul:
  enabled: true
  address: "127.0.0.1:8500"
  token: "test-acl-token"
  wait_time: 15s
  error_backoff: 2s
  topology_kv_prefix: "mysql/source"
mysql_source:
  username: "agent"
  password: "agent-pass"
  database: "mysql"
  operation_timeout: 3s
sql:
  dsn: "agent:agent@tcp(127.0.0.1:6032)/main"
hostgroup_proliferation:
  base_pair_start:
    writer: 1
    reader: 2
  pair_increment: 2
  services_pool: services
  pools:
    - name: services
      writer_hostgroup: 1
      reader_hostgroup: 2
      max_connections: 123
lb_interfaces:
  read_write: "10.0.0.10"
  read_only: "10.0.0.11"
lb_hostgroup_mapping:
  read_write: 1
  read_only: 2
frontend_limits:
  default_max_connections: 100
  regex_rules:
    - name: users
      pattern: "^storeuser.*$"
      max_connections: 200
      default_hostgroup: 3
user_sync:
  writer_priority: true
server_sync:
  disappearance_ttl: 10m
sync_intervals:
  service_watch_fallback: 10s
  user_sync: 20s
  full_reconcile: 30s
query_cache_prefix: "proxysql/query-rules/by-db-cluster"
health:
  config_staleness_threshold: 1m
  fail_on_local_consul_maintenance: true
  query_probes:
    - name: p1
      target: read_only
      query: "SELECT 1"
      timeout: 2s
resilience:
  proxysql:
    max_retries: 7
    initial_backoff: 1s
    max_backoff: 30s
    jitter: 100ms
    ping_interval: 5s
`
	if err := os.WriteFile(path, []byte(strings.TrimSpace(content)), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	vp := viper.New()
	vp.SetConfigFile(path)
	if err := vp.ReadInConfig(); err != nil {
		t.Fatalf("read config with viper: %v", err)
	}
	vp.Set("http_addr", ":20000")

	cfg, err := Load(ModeAgent, path, vp)
	if err != nil {
		t.Fatalf("load should succeed: %v", err)
	}

	if got, want := cfg.HTTPAddr, ":20000"; got != want {
		t.Fatalf("http-addr override mismatch: got %q want %q", got, want)
	}
	if got, want := cfg.ClusterName, "db-store-9"; got != want {
		t.Fatalf("cluster_name mismatch: got %q want %q", got, want)
	}
	if got, want := cfg.LBInterfaces.ReadOnly, "10.0.0.11"; got != want {
		t.Fatalf("lb read_only mismatch: got %q want %q", got, want)
	}
	if got, want := cfg.Resilience.ProxySQL.MaxRetries, 7; got != want {
		t.Fatalf("resilience retries mismatch: got %d want %d", got, want)
	}
	if got, want := cfg.SQL.Retry.MaxRetries, 7; got != want {
		t.Fatalf("sql retry mirror mismatch: got %d want %d", got, want)
	}
	if !cfg.Consul.Enabled {
		t.Fatal("expected consul.enabled=true")
	}
	if got, want := cfg.MySQLSource.Username, "agent"; got != want {
		t.Fatalf("mysql_source.username mismatch: got %q want %q", got, want)
	}
	if got, want := cfg.MySQLSource.Password, "agent-pass"; got != want {
		t.Fatalf("mysql_source.password mismatch: got %q want %q", got, want)
	}
	if got, want := cfg.MySQLSource.Database, "mysql"; got != want {
		t.Fatalf("mysql_source.database mismatch: got %q want %q", got, want)
	}
	if got, want := cfg.ServerSync.DisappearanceTTL.String(), "10m0s"; got != want {
		t.Fatalf("server_sync.disappearance_ttl mismatch: got %q want %q", got, want)
	}
	if got, want := cfg.Health.FailOnLocalConsulMaintenance, true; got != want {
		t.Fatalf("health.fail_on_local_consul_maintenance mismatch: got %v want %v", got, want)
	}
}

func TestValidateRejectsInvalidHostgroupPair(t *testing.T) {
	t.Parallel()

	cfg := Default(ModeAgent)
	cfg.HostgroupProliferation.Pools[0].WriterHostgroup = 2
	cfg.HostgroupProliferation.Pools[0].ReaderHostgroup = 3

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error")
	}
	if !strings.Contains(err.Error(), "writer hostgroup must be odd") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidateRejectsInvalidRegex(t *testing.T) {
	t.Parallel()

	cfg := Default(ModeAgent)
	cfg.FrontendLimits.RegexRules = []FrontendRegexRuleConfig{
		{
			Name:             "broken",
			Pattern:          "[",
			MaxConnections:   10,
			DefaultHostgroup: 1,
		},
	}

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error")
	}
	if !strings.Contains(err.Error(), "frontend_limits.regex_rules") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidateRejectsRoleRebalanceWithoutWeights(t *testing.T) {
	t.Parallel()

	cfg := Default(ModeAgent)
	cfg.HostgroupProliferation.Pools[0].RoleRebalance = true
	cfg.HostgroupProliferation.Pools[0].WriterWeight = 0
	cfg.HostgroupProliferation.Pools[0].ReaderWeight = 100

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error")
	}
	if !strings.Contains(err.Error(), "writer_weight") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidateRejectsInvalidPromotionModuleCombination(t *testing.T) {
	t.Parallel()

	cfg := Default(ModeAgent)
	cfg.Promote.Modules.MySQLUsers.Enabled = false
	cfg.Promote.Modules.MySQLUsers.LoadToRuntime = true

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error")
	}
	if !strings.Contains(err.Error(), "promote.modules.mysql_users") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidateRejectsConsulEnabledWithoutAddress(t *testing.T) {
	t.Parallel()

	cfg := Default(ModeAgent)
	cfg.Consul.Enabled = true
	cfg.Consul.Address = ""
	cfg.Consul.Token = "test-acl-token"

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error")
	}
	if !strings.Contains(err.Error(), "consul.address") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidateRejectsConsulEnabledWithoutToken(t *testing.T) {
	t.Parallel()

	cfg := Default(ModeAgent)
	cfg.Consul.Enabled = true
	cfg.Consul.Address = "127.0.0.1:8500"
	cfg.Consul.Token = ""

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error")
	}
	if !strings.Contains(err.Error(), "consul.token") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidateRejectsConsulEnabledWithoutTopologyKVPrefix(t *testing.T) {
	t.Parallel()

	cfg := Default(ModeAgent)
	cfg.Consul.Enabled = true
	cfg.Consul.Address = "127.0.0.1:8500"
	cfg.Consul.Token = "test-acl-token"
	cfg.Consul.TopologyKVPrefix = ""

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error")
	}
	if !strings.Contains(err.Error(), "consul.topology_kv_prefix") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidateRejectsMySQLSourceTemplateWithoutHostPortPlaceholders(t *testing.T) {
	t.Parallel()

	cfg := Default(ModeAgent)
	cfg.MySQLSource.DSNTemplate = "agent:agent@tcp(127.0.0.1:3306)/mysql"

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error")
	}
	if !strings.Contains(err.Error(), "mysql_source.dsn_template") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidateRejectsNegativeServerDisappearanceTTL(t *testing.T) {
	t.Parallel()

	cfg := Default(ModeAgent)
	cfg.ServerSync.DisappearanceTTL = -1 * time.Second

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error")
	}
	if !strings.Contains(err.Error(), "server_sync.disappearance_ttl") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidateRejectsMySQLSourceMissingPasswordWhenUsernameSet(t *testing.T) {
	t.Parallel()

	cfg := Default(ModeAgent)
	cfg.MySQLSource.DSNTemplate = ""
	cfg.MySQLSource.Username = "agent"
	cfg.MySQLSource.Password = ""

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error")
	}
	if !strings.Contains(err.Error(), "mysql_source.username and mysql_source.password") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidateRejectsHealthConsulMaintenanceToggleWhenConsulDisabled(t *testing.T) {
	t.Parallel()

	cfg := Default(ModeAgent)
	cfg.Consul.Enabled = false
	cfg.Health.FailOnLocalConsulMaintenance = true

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error")
	}
	if !strings.Contains(err.Error(), "health.fail_on_local_consul_maintenance") {
		t.Fatalf("unexpected error: %v", err)
	}
}
