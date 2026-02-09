package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Sample returns a deterministic sample configuration that can be written to disk.
func Sample(mode Mode) Config {
	retry := SQLRetryConfig{
		MaxRetries:     5,
		InitialBackoff: time.Second,
		MaxBackoff:     20 * time.Second,
		Jitter:         300 * time.Millisecond,
		PingInterval:   10 * time.Second,
	}

	cfg := Config{
		Mode:                mode,
		ClusterName:         "db-store-1",
		UpstreamService:     "db-store-1",
		HTTPAddr:            ":8080",
		LogLevel:            "info",
		ReadinessRequireSQL: true,
		Consul: ConsulConfig{
			Enabled:               true,
			Address:               "127.0.0.1:8500",
			Token:                 "replace-with-consul-acl-token",
			Datacenter:            "",
			WaitTime:              30 * time.Second,
			ErrorBackoff:          2 * time.Second,
			TopologyKVPrefix:      "mysql/source",
			AgentServiceName:      "proxysql-agent",
			AgentPeerService:      "proxysql-agent",
			AgentServiceID:        "",
			AgentServiceAddress:   "",
			AgentServicePort:      0,
			AgentServiceCheckPath: "/healthz",
			AgentPrometheusPath:   "/metrics",
			AgentCheckInterval:    10 * time.Second,
			AgentCheckTimeout:     2 * time.Second,
			AgentDeregisterAfter:  2 * time.Minute,
		},
		MySQLSource: MySQLSourceConfig{
			Username:         "agent",
			Password:         "agent",
			Database:         "mysql",
			OperationTimeout: 3 * time.Second,
		},
		SQL: SQLConfig{
			Enabled:          true,
			Driver:           "mysql",
			DSN:              "agent:agent@tcp(127.0.0.1:6032)/main",
			MaxOpenConns:     8,
			MaxIdleConns:     8,
			ConnMaxLifetime:  10 * time.Minute,
			OperationTimeout: 3 * time.Second,
			Retry:            retry,
		},
		HostgroupProliferation: HostgroupProliferationConfig{
			BasePairStart: HostgroupPair{Writer: 1, Reader: 2},
			PairIncrement: 2,
			Pools: []HostgroupPoolConfig{
				{
					Name:             "services",
					WriterHostgroup:  1,
					ReaderHostgroup:  2,
					MaxConnections:   300,
					RoleRebalance:    true,
					WriterWeight:     1,
					ReaderWeight:     1000000,
					WriterMaxReplLag: 0,
					ReaderMaxReplLag: 0,
				},
			},
			ServicesPool: "services",
		},
		ResourceGroups: nil,
		LBInterfaces: LBInterfacesConfig{
			ReadWrite: "127.0.0.1",
			ReadOnly:  "127.0.0.2",
		},
		LBHostgroupMapping: LBHostgroupMappingConfig{
			ReadWrite: 1,
			ReadOnly:  2,
		},
		FrontendLimits: FrontendLimitsConfig{
			DefaultMaxConnections: 300,
			RegexRules:            []FrontendRegexRuleConfig{},
		},
		UserSync: UserSyncConfig{
			WriterPriority: true,
		},
		ServerSync: ServerSyncConfig{
			DisappearanceTTL: 10 * time.Minute,
		},
		SyncIntervals: SyncIntervalsConfig{
			ServiceWatchFallback: 30 * time.Second,
			UserSync:             60 * time.Second,
			FullReconcile:        5 * time.Minute,
		},
		QueryCachePrefix:  "proxysql/query-rules/by-db-cluster",
		PromoteSaveToDisk: false,
		Promote: PromotionConfig{
			SaveToDisk: false,
			Modules: PromotionModulesConfig{
				MySQLServers:               defaultPromotionModuleConfig(),
				MySQLReplicationHostgroups: defaultPromotionModuleConfig(),
				MySQLHostgroupAttributes:   defaultPromotionModuleConfig(),
				MySQLUsers:                 defaultPromotionModuleConfig(),
				MySQLQueryRules:            defaultPromotionModuleConfig(),
			},
		},
		DryRun: false,
		Health: HealthConfig{
			ConfigStalenessThreshold:     2 * time.Minute,
			FailOnLocalConsulMaintenance: false,
			QueryProbes: []QueryProbeConfig{
				{
					Name:    "rw-probe",
					Target:  "read_write",
					Query:   "SELECT 1",
					Timeout: 2 * time.Second,
				},
				{
					Name:    "ro-probe",
					Target:  "read_only",
					Query:   "SELECT @@read_only",
					Timeout: 2 * time.Second,
				},
			},
			ProbeTargets: HealthProbeTargetsConfig{
				ReadWriteDSN: "",
				ReadOnlyDSN:  "",
			},
		},
		Resilience: ResilienceConfig{
			ProxySQL: retry,
		},
	}

	return cfg
}

// SampleYAML renders the sample config as YAML bytes.
func SampleYAML(mode Mode) ([]byte, error) {
	cfg := Sample(mode)
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("sample config is invalid: %w", err)
	}

	raw, err := yaml.Marshal(cfg)
	if err != nil {
		return nil, fmt.Errorf("marshal sample yaml: %w", err)
	}
	return raw, nil
}

// WriteSampleFile writes a sample config file to disk.
func WriteSampleFile(path string, mode Mode, overwrite bool) error {
	path = strings.TrimSpace(path)
	if path == "" {
		return errors.New("output path cannot be empty")
	}

	raw, err := SampleYAML(mode)
	if err != nil {
		return err
	}

	if !overwrite {
		if _, statErr := os.Stat(path); statErr == nil {
			return fmt.Errorf("output file %q already exists (use --overwrite to replace it)", path)
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return fmt.Errorf("check output file %q: %w", path, statErr)
		}
	}

	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create output directory %q: %w", dir, err)
		}
	}

	if err := os.WriteFile(path, raw, 0o644); err != nil {
		return fmt.Errorf("write sample config %q: %w", path, err)
	}
	return nil
}
