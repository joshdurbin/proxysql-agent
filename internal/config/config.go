package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/viper"
	"gopkg.in/yaml.v3"
)

type Mode string

const (
	ModeAgent Mode = "agent"
	ModeStats Mode = "stats"
)

func ParseMode(raw string) (Mode, error) {
	mode := Mode(strings.TrimSpace(strings.ToLower(raw)))
	switch mode {
	case ModeAgent, ModeStats:
		return mode, nil
	default:
		return "", fmt.Errorf("invalid mode %q: expected agent or stats", raw)
	}
}

type SQLRetryConfig struct {
	MaxRetries     int           `yaml:"max_retries"`
	InitialBackoff time.Duration `yaml:"initial_backoff"`
	MaxBackoff     time.Duration `yaml:"max_backoff"`
	Jitter         time.Duration `yaml:"jitter"`
	PingInterval   time.Duration `yaml:"ping_interval"`
}

type SQLConfig struct {
	Enabled          bool           `yaml:"enabled"`
	Driver           string         `yaml:"driver"`
	DSN              string         `yaml:"dsn"`
	MaxOpenConns     int            `yaml:"max_open_conns"`
	MaxIdleConns     int            `yaml:"max_idle_conns"`
	ConnMaxLifetime  time.Duration  `yaml:"conn_max_lifetime"`
	OperationTimeout time.Duration  `yaml:"operation_timeout"`
	Retry            SQLRetryConfig `yaml:"retry"`
}

type MySQLSourceConfig struct {
	DSNTemplate      string        `yaml:"dsn_template"`
	Username         string        `yaml:"username"`
	Password         string        `yaml:"password"`
	Database         string        `yaml:"database"`
	OperationTimeout time.Duration `yaml:"operation_timeout"`
}

type HostgroupPair struct {
	Writer int `yaml:"writer"`
	Reader int `yaml:"reader"`
}

type HostgroupPoolConfig struct {
	Name             string   `yaml:"name"`
	WriterHostgroup  int      `yaml:"writer_hostgroup"`
	ReaderHostgroup  int      `yaml:"reader_hostgroup"`
	MaxConnections   int      `yaml:"max_connections"`
	RoleRebalance    bool     `yaml:"role_rebalance"`
	WriterWeight     int      `yaml:"writer_weight"`
	ReaderWeight     int      `yaml:"reader_weight"`
	WriterMaxReplLag int      `yaml:"writer_max_replication_lag"`
	ReaderMaxReplLag int      `yaml:"reader_max_replication_lag"`
	InitConnect      string   `yaml:"init_connect"`
	Usernames        []string `yaml:"usernames"`
	UsernamePatterns []string `yaml:"username_patterns"`
	ServiceClasses   []string `yaml:"service_classes"`
}

type HostgroupProliferationConfig struct {
	BasePairStart HostgroupPair         `yaml:"base_pair_start"`
	PairIncrement int                   `yaml:"pair_increment"`
	Pools         []HostgroupPoolConfig `yaml:"pools"`
	ServicesPool  string                `yaml:"services_pool"`
}

type ResourceGroupConfig struct {
	Name            string `yaml:"name"`
	WriterHostgroup int    `yaml:"writer_hostgroup"`
	ReaderHostgroup int    `yaml:"reader_hostgroup"`
	InitConnect     string `yaml:"init_connect"`
}

type LBInterfacesConfig struct {
	ReadWrite string `yaml:"read_write"`
	ReadOnly  string `yaml:"read_only"`
}

type LBHostgroupMappingConfig struct {
	ReadWrite int `yaml:"read_write"`
	ReadOnly  int `yaml:"read_only"`
}

type FrontendRegexRuleConfig struct {
	Name             string `yaml:"name"`
	Pattern          string `yaml:"pattern"`
	MaxConnections   int    `yaml:"max_connections"`
	DefaultHostgroup int    `yaml:"default_hostgroup"`
}

type FrontendLimitsConfig struct {
	DefaultMaxConnections int                       `yaml:"default_max_connections"`
	RegexRules            []FrontendRegexRuleConfig `yaml:"regex_rules"`
}

type UserSyncConfig struct {
	WriterPriority bool `yaml:"writer_priority"`
}

type ServerSyncConfig struct {
	DisappearanceTTL time.Duration `yaml:"disappearance_ttl"`
}

type SyncIntervalsConfig struct {
	ServiceWatchFallback time.Duration `yaml:"service_watch_fallback"`
	UserSync             time.Duration `yaml:"user_sync"`
	FullReconcile        time.Duration `yaml:"full_reconcile"`
}

type QueryProbeConfig struct {
	Name    string        `yaml:"name"`
	Target  string        `yaml:"target"`
	Query   string        `yaml:"query"`
	Timeout time.Duration `yaml:"timeout"`
}

type HealthProbeTargetsConfig struct {
	ReadWriteDSN string `yaml:"read_write_dsn"`
	ReadOnlyDSN  string `yaml:"read_only_dsn"`
}

type HealthConfig struct {
	ConfigStalenessThreshold     time.Duration            `yaml:"config_staleness_threshold"`
	FailOnLocalConsulMaintenance bool                     `yaml:"fail_on_local_consul_maintenance"`
	QueryProbes                  []QueryProbeConfig       `yaml:"query_probes"`
	ProbeTargets                 HealthProbeTargetsConfig `yaml:"probe_targets"`
}

type ResilienceConfig struct {
	ProxySQL SQLRetryConfig `yaml:"proxysql"`
}

type ConsulConfig struct {
	Enabled               bool          `yaml:"enabled"`
	Address               string        `yaml:"address"`
	Token                 string        `yaml:"token"`
	Datacenter            string        `yaml:"datacenter"`
	WaitTime              time.Duration `yaml:"wait_time"`
	ErrorBackoff          time.Duration `yaml:"error_backoff"`
	TopologyKVPrefix      string        `yaml:"topology_kv_prefix"`
	AgentServiceName      string        `yaml:"agent_service_name"`
	AgentPeerService      string        `yaml:"agent_peer_service"`
	AgentServiceID        string        `yaml:"agent_service_id"`
	AgentServiceAddress   string        `yaml:"agent_service_address"`
	AgentServicePort      int           `yaml:"agent_service_port"`
	AgentServiceCheckPath string        `yaml:"agent_service_check_path"`
	AgentPrometheusPath   string        `yaml:"agent_prometheus_path"`
	AgentCheckInterval    time.Duration `yaml:"agent_check_interval"`
	AgentCheckTimeout     time.Duration `yaml:"agent_check_timeout"`
	AgentDeregisterAfter  time.Duration `yaml:"agent_deregister_after"`
}

type PromotionModuleConfig struct {
	Enabled       bool `yaml:"enabled"`
	LoadToRuntime bool `yaml:"load_to_runtime"`
	SaveToDisk    bool `yaml:"save_to_disk"`
}

type PromotionModulesConfig struct {
	MySQLServers               PromotionModuleConfig `yaml:"mysql_servers"`
	MySQLReplicationHostgroups PromotionModuleConfig `yaml:"mysql_replication_hostgroups"`
	MySQLHostgroupAttributes   PromotionModuleConfig `yaml:"mysql_hostgroup_attributes"`
	MySQLUsers                 PromotionModuleConfig `yaml:"mysql_users"`
	MySQLQueryRules            PromotionModuleConfig `yaml:"mysql_query_rules"`
}

type PromotionConfig struct {
	SaveToDisk bool                   `yaml:"save_to_disk"`
	Modules    PromotionModulesConfig `yaml:"modules"`
}

type Config struct {
	Mode                Mode              `yaml:"-"`
	ConfigPath          string            `yaml:"-"`
	ClusterName         string            `yaml:"cluster_name"`
	UpstreamService     string            `yaml:"upstream_service"`
	HTTPAddr            string            `yaml:"http_addr"`
	LogLevel            string            `yaml:"log_level"`
	ReadinessRequireSQL bool              `yaml:"readiness_require_sql"`
	Consul              ConsulConfig      `yaml:"consul"`
	MySQLSource         MySQLSourceConfig `yaml:"mysql_source"`

	SQL                    SQLConfig                    `yaml:"sql"`
	HostgroupProliferation HostgroupProliferationConfig `yaml:"hostgroup_proliferation"`
	ResourceGroups         []ResourceGroupConfig        `yaml:"resource_groups"`
	LBInterfaces           LBInterfacesConfig           `yaml:"lb_interfaces"`
	LBHostgroupMapping     LBHostgroupMappingConfig     `yaml:"lb_hostgroup_mapping"`
	FrontendLimits         FrontendLimitsConfig         `yaml:"frontend_limits"`
	UserSync               UserSyncConfig               `yaml:"user_sync"`
	ServerSync             ServerSyncConfig             `yaml:"server_sync"`
	SyncIntervals          SyncIntervalsConfig          `yaml:"sync_intervals"`
	QueryCachePrefix       string                       `yaml:"query_cache_prefix"`
	PromoteSaveToDisk      bool                         `yaml:"promote_save_to_disk"` // Deprecated: use promote.save_to_disk
	Promote                PromotionConfig              `yaml:"promote"`
	DryRun                 bool                         `yaml:"dry_run"`
	Health                 HealthConfig                 `yaml:"health"`
	Resilience             ResilienceConfig             `yaml:"resilience"`
}

func Default(mode Mode) Config {
	retry := SQLRetryConfig{
		MaxRetries:     envIntOrDefault("PROXYSQL_AGENT_SQL_MAX_RETRIES", 4),
		InitialBackoff: envDurationOrDefault("PROXYSQL_AGENT_SQL_INITIAL_BACKOFF", time.Second),
		MaxBackoff:     envDurationOrDefault("PROXYSQL_AGENT_SQL_MAX_BACKOFF", 15*time.Second),
		Jitter:         envDurationOrDefault("PROXYSQL_AGENT_SQL_JITTER", 250*time.Millisecond),
		PingInterval:   envDurationOrDefault("PROXYSQL_AGENT_SQL_PING_INTERVAL", 10*time.Second),
	}

	cfg := Config{
		Mode:                mode,
		ClusterName:         envOrDefault("PROXYSQL_AGENT_CLUSTER_NAME", "db-default"),
		UpstreamService:     envOrDefault("PROXYSQL_AGENT_UPSTREAM_SERVICE", "db-default"),
		HTTPAddr:            envOrDefault("PROXYSQL_AGENT_HTTP_ADDR", ":8080"),
		LogLevel:            envOrDefault("PROXYSQL_AGENT_LOG_LEVEL", "info"),
		ReadinessRequireSQL: envBoolOrDefault("PROXYSQL_AGENT_READINESS_REQUIRE_SQL", false),
		Consul: ConsulConfig{
			Enabled:               envBoolOrDefault("PROXYSQL_AGENT_CONSUL_ENABLED", false),
			Address:               envOrDefault("PROXYSQL_AGENT_CONSUL_HTTP_ADDR", "127.0.0.1:8500"),
			Token:                 strings.TrimSpace(os.Getenv("PROXYSQL_AGENT_CONSUL_TOKEN")),
			Datacenter:            envOrDefault("PROXYSQL_AGENT_CONSUL_DATACENTER", ""),
			WaitTime:              envDurationOrDefault("PROXYSQL_AGENT_CONSUL_WAIT_TIME", 30*time.Second),
			ErrorBackoff:          envDurationOrDefault("PROXYSQL_AGENT_CONSUL_ERROR_BACKOFF", 2*time.Second),
			TopologyKVPrefix:      envOrDefault("PROXYSQL_AGENT_CONSUL_TOPOLOGY_KV_PREFIX", "mysql/source"),
			AgentServiceName:      envOrDefault("PROXYSQL_AGENT_CONSUL_AGENT_SERVICE_NAME", "proxysql-agent"),
			AgentPeerService:      envOrDefault("PROXYSQL_AGENT_CONSUL_AGENT_PEER_SERVICE", "proxysql-agent"),
			AgentServiceID:        strings.TrimSpace(os.Getenv("PROXYSQL_AGENT_CONSUL_AGENT_SERVICE_ID")),
			AgentServiceAddress:   strings.TrimSpace(os.Getenv("PROXYSQL_AGENT_CONSUL_AGENT_SERVICE_ADDRESS")),
			AgentServicePort:      envIntOrDefault("PROXYSQL_AGENT_CONSUL_AGENT_SERVICE_PORT", 0),
			AgentServiceCheckPath: envOrDefault("PROXYSQL_AGENT_CONSUL_AGENT_SERVICE_CHECK_PATH", "/healthz"),
			AgentPrometheusPath:   envOrDefault("PROXYSQL_AGENT_CONSUL_AGENT_PROMETHEUS_PATH", "/metrics"),
			AgentCheckInterval:    envDurationOrDefault("PROXYSQL_AGENT_CONSUL_AGENT_CHECK_INTERVAL", 10*time.Second),
			AgentCheckTimeout:     envDurationOrDefault("PROXYSQL_AGENT_CONSUL_AGENT_CHECK_TIMEOUT", 2*time.Second),
			AgentDeregisterAfter:  envDurationOrDefault("PROXYSQL_AGENT_CONSUL_AGENT_DEREGISTER_AFTER", 2*time.Minute),
		},
		MySQLSource: MySQLSourceConfig{
			DSNTemplate:      envOrDefault("PROXYSQL_AGENT_MYSQL_SOURCE_DSN_TEMPLATE", ""),
			Username:         strings.TrimSpace(os.Getenv("PROXYSQL_AGENT_MYSQL_SOURCE_USERNAME")),
			Password:         os.Getenv("PROXYSQL_AGENT_MYSQL_SOURCE_PASSWORD"),
			Database:         envOrDefault("PROXYSQL_AGENT_MYSQL_SOURCE_DATABASE", ""),
			OperationTimeout: envDurationOrDefault("PROXYSQL_AGENT_MYSQL_SOURCE_OPERATION_TIMEOUT", 3*time.Second),
		},
		SQL: SQLConfig{
			Enabled:          false,
			Driver:           envOrDefault("PROXYSQL_AGENT_SQL_DRIVER", "mysql"),
			DSN:              strings.TrimSpace(os.Getenv("PROXYSQL_AGENT_PROXYSQL_ADMIN_DSN")),
			MaxOpenConns:     envIntOrDefault("PROXYSQL_AGENT_SQL_MAX_OPEN_CONNS", 5),
			MaxIdleConns:     envIntOrDefault("PROXYSQL_AGENT_SQL_MAX_IDLE_CONNS", 5),
			ConnMaxLifetime:  envDurationOrDefault("PROXYSQL_AGENT_SQL_CONN_MAX_LIFETIME", 5*time.Minute),
			OperationTimeout: envDurationOrDefault("PROXYSQL_AGENT_SQL_OPERATION_TIMEOUT", 3*time.Second),
			Retry:            retry,
		},
		HostgroupProliferation: HostgroupProliferationConfig{
			BasePairStart: HostgroupPair{Writer: 1, Reader: 2},
			PairIncrement: 2,
			Pools: []HostgroupPoolConfig{
				{
					Name:            "services",
					WriterHostgroup: 1,
					ReaderHostgroup: 2,
					MaxConnections:  300,
					RoleRebalance:   false,
				},
			},
			ServicesPool: "services",
		},
		LBInterfaces: LBInterfacesConfig{
			ReadWrite: envOrDefault("PROXYSQL_AGENT_LB_READ_WRITE", "127.0.0.1"),
			ReadOnly:  envOrDefault("PROXYSQL_AGENT_LB_READ_ONLY", "127.0.0.2"),
		},
		LBHostgroupMapping: LBHostgroupMappingConfig{
			ReadWrite: 1,
			ReadOnly:  2,
		},
		FrontendLimits: FrontendLimitsConfig{
			DefaultMaxConnections: envIntOrDefault("PROXYSQL_AGENT_FRONTEND_DEFAULT_MAX_CONNECTIONS", 1000),
			RegexRules:            []FrontendRegexRuleConfig{},
		},
		UserSync: UserSyncConfig{
			WriterPriority: envBoolOrDefault("PROXYSQL_AGENT_USER_WRITER_PRIORITY", true),
		},
		ServerSync: ServerSyncConfig{
			DisappearanceTTL: envDurationOrDefault("PROXYSQL_AGENT_SERVER_DISAPPEARANCE_TTL", 5*time.Minute),
		},
		SyncIntervals: SyncIntervalsConfig{
			ServiceWatchFallback: envDurationOrDefault("PROXYSQL_AGENT_SYNC_SERVICE_WATCH_FALLBACK", 30*time.Second),
			UserSync:             envDurationOrDefault("PROXYSQL_AGENT_SYNC_USER", 60*time.Second),
			FullReconcile:        envDurationOrDefault("PROXYSQL_AGENT_SYNC_FULL_RECONCILE", 5*time.Minute),
		},
		QueryCachePrefix:  envOrDefault("PROXYSQL_AGENT_QUERY_CACHE_PREFIX", "proxysql/query-rules/by-db-cluster"),
		PromoteSaveToDisk: envBoolOrDefault("PROXYSQL_AGENT_PROMOTE_SAVE_TO_DISK", false),
		Promote: PromotionConfig{
			SaveToDisk: envBoolOrDefault("PROXYSQL_AGENT_PROMOTE_SAVE_TO_DISK", false),
			Modules: PromotionModulesConfig{
				MySQLServers:               defaultPromotionModuleConfig(),
				MySQLReplicationHostgroups: defaultPromotionModuleConfig(),
				MySQLHostgroupAttributes:   defaultPromotionModuleConfig(),
				MySQLUsers:                 defaultPromotionModuleConfig(),
				MySQLQueryRules:            defaultPromotionModuleConfig(),
			},
		},
		DryRun: envBoolOrDefault("PROXYSQL_AGENT_DRY_RUN", false),
		Health: HealthConfig{
			ConfigStalenessThreshold:     envDurationOrDefault("PROXYSQL_AGENT_HEALTH_CONFIG_STALENESS_THRESHOLD", 2*time.Minute),
			FailOnLocalConsulMaintenance: envBoolOrDefault("PROXYSQL_AGENT_HEALTH_FAIL_ON_LOCAL_CONSUL_MAINTENANCE", false),
			QueryProbes:                  []QueryProbeConfig{},
			ProbeTargets: HealthProbeTargetsConfig{
				ReadWriteDSN: strings.TrimSpace(os.Getenv("PROXYSQL_AGENT_HEALTH_PROBE_READ_WRITE_DSN")),
				ReadOnlyDSN:  strings.TrimSpace(os.Getenv("PROXYSQL_AGENT_HEALTH_PROBE_READ_ONLY_DSN")),
			},
		},
		Resilience: ResilienceConfig{
			ProxySQL: retry,
		},
	}

	if strings.TrimSpace(cfg.SQL.DSN) != "" {
		cfg.SQL.Enabled = true
	}

	return cfg
}

func defaultPromotionModuleConfig() PromotionModuleConfig {
	return PromotionModuleConfig{
		Enabled:       true,
		LoadToRuntime: true,
		SaveToDisk:    false,
	}
}

func Load(mode Mode, configPath string, vp *viper.Viper) (Config, error) {
	cfg := Default(mode)
	cfg.ConfigPath = strings.TrimSpace(configPath)

	if vp != nil {
		if err := mergeFromViper(&cfg, vp); err != nil {
			return Config{}, err
		}
	}

	cfg.SQL.DSN = strings.TrimSpace(cfg.SQL.DSN)
	cfg.SQL.Enabled = cfg.SQL.DSN != ""
	cfg.SQL.Retry = cfg.Resilience.ProxySQL
	if cfg.PromoteSaveToDisk {
		cfg.Promote.SaveToDisk = true
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func mergeFromViper(cfg *Config, vp *viper.Viper) error {
	settings := vp.AllSettings()
	if len(settings) == 0 {
		return nil
	}

	normalized := normalizeMap(settings)
	raw, err := yaml.Marshal(normalized)
	if err != nil {
		return fmt.Errorf("marshal viper settings: %w", err)
	}

	decoder := yaml.NewDecoder(bytes.NewReader(raw))
	decoder.KnownFields(true)
	if err := decoder.Decode(cfg); err != nil {
		return fmt.Errorf("decode viper settings: %w", err)
	}

	return nil
}

func normalizeMap(input map[string]any) map[string]any {
	out := make(map[string]any, len(input))
	for key, value := range input {
		normalizedKey := strings.ReplaceAll(key, "-", "_")
		parts := strings.Split(normalizedKey, ".")
		setNestedValue(out, parts, normalizeValue(value))
	}
	return out
}

func normalizeValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		return normalizeMap(typed)
	case map[any]any:
		converted := make(map[string]any, len(typed))
		for k, v := range typed {
			converted[fmt.Sprint(k)] = v
		}
		return normalizeMap(converted)
	case []any:
		result := make([]any, 0, len(typed))
		for _, item := range typed {
			result = append(result, normalizeValue(item))
		}
		return result
	default:
		return value
	}
}

func setNestedValue(target map[string]any, parts []string, value any) {
	if len(parts) == 0 {
		return
	}
	if len(parts) == 1 {
		target[parts[0]] = value
		return
	}

	head := parts[0]
	nextRaw, ok := target[head]
	if !ok {
		next := make(map[string]any)
		target[head] = next
		setNestedValue(next, parts[1:], value)
		return
	}

	next, ok := nextRaw.(map[string]any)
	if !ok {
		next = make(map[string]any)
		target[head] = next
	}
	setNestedValue(next, parts[1:], value)
}

func (c Config) Validate() error {
	if c.Mode != ModeAgent && c.Mode != ModeStats {
		return fmt.Errorf("invalid mode %q", c.Mode)
	}
	if strings.TrimSpace(c.ClusterName) == "" {
		return errors.New("cluster_name cannot be empty")
	}
	if strings.TrimSpace(c.UpstreamService) == "" {
		return errors.New("upstream_service cannot be empty")
	}
	if strings.TrimSpace(c.HTTPAddr) == "" {
		return errors.New("http-addr cannot be empty")
	}
	if strings.TrimSpace(c.LogLevel) == "" {
		return errors.New("log-level cannot be empty")
	}
	if strings.TrimSpace(c.QueryCachePrefix) == "" {
		return errors.New("query_cache_prefix cannot be empty")
	}
	if err := validateConsul(c.Consul); err != nil {
		return err
	}
	if err := validateMySQLSource(c.MySQLSource); err != nil {
		return err
	}

	if err := validateSQL(c.SQL); err != nil {
		return err
	}
	if err := validateRetry(c.Resilience.ProxySQL); err != nil {
		return fmt.Errorf("resilience.proxysql invalid: %w", err)
	}
	if err := validateHostgroupProliferation(c.HostgroupProliferation); err != nil {
		return err
	}
	if err := validateResourceGroups(c.ResourceGroups); err != nil {
		return err
	}
	if err := validateLBConfig(c.LBInterfaces, c.LBHostgroupMapping); err != nil {
		return err
	}
	if err := validateFrontendLimits(c.FrontendLimits); err != nil {
		return err
	}
	if err := validateUserSync(c.UserSync); err != nil {
		return err
	}
	if err := validateServerSync(c.ServerSync); err != nil {
		return err
	}
	if err := validateSyncIntervals(c.SyncIntervals); err != nil {
		return err
	}
	if err := validateHealthConfig(c.Health); err != nil {
		return err
	}
	if c.Health.FailOnLocalConsulMaintenance && !c.Consul.Enabled {
		return errors.New("health.fail_on_local_consul_maintenance requires consul.enabled=true")
	}
	if err := validatePromotionConfig(c.Promote); err != nil {
		return err
	}

	return nil
}

func (c Config) Redacted() map[string]any {
	maskedDSN := ""
	if c.SQL.DSN != "" {
		maskedDSN = redactDSN(c.SQL.DSN)
	}

	return map[string]any{
		"config_path":      c.ConfigPath,
		"mode":             c.Mode,
		"cluster_name":     c.ClusterName,
		"upstream_service": c.UpstreamService,
		"http_addr":        c.HTTPAddr,
		"log_level":        c.LogLevel,
		"consul": map[string]any{
			"enabled":                  c.Consul.Enabled,
			"address":                  c.Consul.Address,
			"token":                    redactToken(c.Consul.Token),
			"datacenter":               c.Consul.Datacenter,
			"wait_time":                c.Consul.WaitTime,
			"error_backoff":            c.Consul.ErrorBackoff,
			"agent_service_name":       c.Consul.AgentServiceName,
			"agent_peer_service":       c.Consul.AgentPeerService,
			"agent_service_id":         c.Consul.AgentServiceID,
			"agent_service_address":    c.Consul.AgentServiceAddress,
			"agent_service_port":       c.Consul.AgentServicePort,
			"agent_service_check_path": c.Consul.AgentServiceCheckPath,
			"agent_prometheus_path":    c.Consul.AgentPrometheusPath,
			"agent_check_interval":     c.Consul.AgentCheckInterval,
			"agent_check_timeout":      c.Consul.AgentCheckTimeout,
			"agent_deregister_after":   c.Consul.AgentDeregisterAfter,
		},
		"mysql_source": map[string]any{
			"dsn_template":      redactDSN(c.MySQLSource.DSNTemplate),
			"username":          c.MySQLSource.Username,
			"password":          redactToken(c.MySQLSource.Password),
			"database":          c.MySQLSource.Database,
			"operation_timeout": c.MySQLSource.OperationTimeout,
		},
		"readiness_require_sql":   c.ReadinessRequireSQL,
		"query_cache_prefix":      c.QueryCachePrefix,
		"promote_save_to_disk":    c.PromoteSaveToDisk,
		"promote":                 c.Promote,
		"dry_run":                 c.DryRun,
		"hostgroup_proliferation": c.HostgroupProliferation,
		"resource_groups":         c.ResourceGroups,
		"lb_interfaces":           c.LBInterfaces,
		"lb_hostgroup_mapping":    c.LBHostgroupMapping,
		"frontend_limits":         c.FrontendLimits,
		"user_sync":               c.UserSync,
		"server_sync":             c.ServerSync,
		"sync_intervals":          c.SyncIntervals,
		"health": map[string]any{
			"config_staleness_threshold":       c.Health.ConfigStalenessThreshold,
			"fail_on_local_consul_maintenance": c.Health.FailOnLocalConsulMaintenance,
			"query_probes":                     c.Health.QueryProbes,
			"probe_targets": map[string]any{
				"read_write_dsn": redactDSN(c.Health.ProbeTargets.ReadWriteDSN),
				"read_only_dsn":  redactDSN(c.Health.ProbeTargets.ReadOnlyDSN),
			},
		},
		"resilience": c.Resilience,
		"sql": map[string]any{
			"enabled":           c.SQL.Enabled,
			"driver":            c.SQL.Driver,
			"dsn":               maskedDSN,
			"max_open_conns":    c.SQL.MaxOpenConns,
			"max_idle_conns":    c.SQL.MaxIdleConns,
			"conn_max_lifetime": c.SQL.ConnMaxLifetime.String(),
			"operation_timeout": c.SQL.OperationTimeout.String(),
			"retry": map[string]any{
				"max_retries":     c.SQL.Retry.MaxRetries,
				"initial_backoff": c.SQL.Retry.InitialBackoff.String(),
				"max_backoff":     c.SQL.Retry.MaxBackoff.String(),
				"jitter":          c.SQL.Retry.Jitter.String(),
				"ping_interval":   c.SQL.Retry.PingInterval.String(),
			},
		},
	}
}

func validateSQL(cfg SQLConfig) error {
	if cfg.Enabled {
		if strings.TrimSpace(cfg.Driver) == "" {
			return errors.New("sql-driver cannot be empty when SQL is enabled")
		}
		if strings.TrimSpace(cfg.DSN) == "" {
			return errors.New("proxysql-admin-dsn cannot be empty when SQL is enabled")
		}
	}

	if cfg.MaxOpenConns < 0 || cfg.MaxIdleConns < 0 {
		return errors.New("sql connection counts cannot be negative")
	}
	if cfg.OperationTimeout <= 0 {
		return errors.New("sql-operation-timeout must be greater than zero")
	}
	if cfg.ConnMaxLifetime < 0 {
		return errors.New("sql-conn-max-lifetime cannot be negative")
	}
	if err := validateRetry(cfg.Retry); err != nil {
		return fmt.Errorf("sql.retry invalid: %w", err)
	}
	return nil
}

func validateConsul(cfg ConsulConfig) error {
	if cfg.Enabled {
		if strings.TrimSpace(cfg.Address) == "" {
			return errors.New("consul.address cannot be empty when consul.enabled=true")
		}
		if strings.TrimSpace(cfg.Token) == "" {
			return errors.New("consul.token (ACL token) cannot be empty when consul.enabled=true")
		}
		if strings.TrimSpace(cfg.AgentServiceName) == "" {
			return errors.New("consul.agent_service_name cannot be empty when consul.enabled=true")
		}
		if strings.TrimSpace(cfg.AgentPeerService) == "" {
			return errors.New("consul.agent_peer_service cannot be empty when consul.enabled=true")
		}
		if strings.TrimSpace(cfg.TopologyKVPrefix) == "" {
			return errors.New("consul.topology_kv_prefix cannot be empty when consul.enabled=true")
		}
		if strings.HasPrefix(strings.TrimSpace(cfg.TopologyKVPrefix), "/") {
			return errors.New("consul.topology_kv_prefix must not start with '/'")
		}
		if strings.TrimSpace(cfg.AgentServiceCheckPath) == "" {
			return errors.New("consul.agent_service_check_path cannot be empty when consul.enabled=true")
		}
		if !strings.HasPrefix(strings.TrimSpace(cfg.AgentServiceCheckPath), "/") {
			return errors.New("consul.agent_service_check_path must start with '/'")
		}
		if strings.TrimSpace(cfg.AgentPrometheusPath) == "" {
			return errors.New("consul.agent_prometheus_path cannot be empty when consul.enabled=true")
		}
		if !strings.HasPrefix(strings.TrimSpace(cfg.AgentPrometheusPath), "/") {
			return errors.New("consul.agent_prometheus_path must start with '/'")
		}
		if cfg.AgentServicePort < 0 {
			return errors.New("consul.agent_service_port cannot be negative")
		}
		if cfg.AgentCheckInterval <= 0 {
			return errors.New("consul.agent_check_interval must be greater than zero")
		}
		if cfg.AgentCheckTimeout <= 0 {
			return errors.New("consul.agent_check_timeout must be greater than zero")
		}
		if cfg.AgentDeregisterAfter <= 0 {
			return errors.New("consul.agent_deregister_after must be greater than zero")
		}
	}
	if cfg.WaitTime <= 0 {
		return errors.New("consul.wait_time must be greater than zero")
	}
	if cfg.ErrorBackoff <= 0 {
		return errors.New("consul.error_backoff must be greater than zero")
	}
	return nil
}

func validateMySQLSource(cfg MySQLSourceConfig) error {
	if cfg.OperationTimeout <= 0 {
		return errors.New("mysql_source.operation_timeout must be greater than zero")
	}

	template := strings.TrimSpace(cfg.DSNTemplate)
	if template != "" {
		if !strings.Contains(template, "%s") {
			return errors.New("mysql_source.dsn_template must include %s for host")
		}
		if !strings.Contains(template, "%d") {
			return errors.New("mysql_source.dsn_template must include %d for port")
		}
		return nil
	}

	username := strings.TrimSpace(cfg.Username)
	password := cfg.Password
	hasUsername := username != ""
	hasPassword := password != ""
	if !hasUsername && !hasPassword {
		return nil
	}
	if !hasUsername || !hasPassword {
		return errors.New("mysql_source.username and mysql_source.password must both be set when mysql_source.dsn_template is empty")
	}
	return nil
}

func validateRetry(cfg SQLRetryConfig) error {
	if cfg.MaxRetries < 0 {
		return errors.New("max_retries cannot be negative")
	}
	if cfg.InitialBackoff <= 0 || cfg.MaxBackoff <= 0 || cfg.PingInterval <= 0 {
		return errors.New("retry durations must be greater than zero")
	}
	if cfg.MaxBackoff < cfg.InitialBackoff {
		return errors.New("max_backoff must be greater than or equal to initial_backoff")
	}
	if cfg.Jitter < 0 {
		return errors.New("jitter cannot be negative")
	}
	return nil
}

func validateHostgroupProliferation(cfg HostgroupProliferationConfig) error {
	if cfg.PairIncrement <= 0 || cfg.PairIncrement%2 != 0 {
		return errors.New("hostgroup_proliferation.pair_increment must be a positive even number")
	}
	if err := validateWriterReaderPair("hostgroup_proliferation.base_pair_start", cfg.BasePairStart.Writer, cfg.BasePairStart.Reader); err != nil {
		return err
	}
	if len(cfg.Pools) == 0 {
		return errors.New("hostgroup_proliferation.pools must contain at least one pool")
	}

	names := make(map[string]struct{}, len(cfg.Pools))
	hostgroups := make(map[int]struct{}, len(cfg.Pools)*2)
	for i, pool := range cfg.Pools {
		prefix := fmt.Sprintf("hostgroup_proliferation.pools[%d]", i)
		if strings.TrimSpace(pool.Name) == "" {
			return fmt.Errorf("%s.name cannot be empty", prefix)
		}
		if _, ok := names[pool.Name]; ok {
			return fmt.Errorf("duplicate hostgroup pool name %q", pool.Name)
		}
		names[pool.Name] = struct{}{}

		if err := validateWriterReaderPair(prefix, pool.WriterHostgroup, pool.ReaderHostgroup); err != nil {
			return err
		}
		if pool.MaxConnections <= 0 {
			return fmt.Errorf("%s.max_connections must be greater than zero", prefix)
		}
		if pool.WriterWeight < 0 {
			return fmt.Errorf("%s.writer_weight cannot be negative", prefix)
		}
		if pool.ReaderWeight < 0 {
			return fmt.Errorf("%s.reader_weight cannot be negative", prefix)
		}
		if pool.WriterMaxReplLag < 0 {
			return fmt.Errorf("%s.writer_max_replication_lag cannot be negative", prefix)
		}
		if pool.ReaderMaxReplLag < 0 {
			return fmt.Errorf("%s.reader_max_replication_lag cannot be negative", prefix)
		}
		if pool.RoleRebalance {
			if pool.WriterWeight <= 0 {
				return fmt.Errorf("%s.writer_weight must be greater than zero when role_rebalance=true", prefix)
			}
			if pool.ReaderWeight <= 0 {
				return fmt.Errorf("%s.reader_weight must be greater than zero when role_rebalance=true", prefix)
			}
		}
		if _, ok := hostgroups[pool.WriterHostgroup]; ok {
			return fmt.Errorf("hostgroup id %d is reused across pools", pool.WriterHostgroup)
		}
		hostgroups[pool.WriterHostgroup] = struct{}{}
		if _, ok := hostgroups[pool.ReaderHostgroup]; ok {
			return fmt.Errorf("hostgroup id %d is reused across pools", pool.ReaderHostgroup)
		}
		hostgroups[pool.ReaderHostgroup] = struct{}{}

		for j, pattern := range pool.UsernamePatterns {
			if strings.TrimSpace(pattern) == "" {
				return fmt.Errorf("%s.username_patterns[%d] cannot be empty", prefix, j)
			}
			if _, err := regexp.Compile(pattern); err != nil {
				return fmt.Errorf("%s.username_patterns[%d] is invalid: %w", prefix, j, err)
			}
		}
	}

	if cfg.ServicesPool != "" {
		if _, ok := names[cfg.ServicesPool]; !ok {
			return fmt.Errorf("hostgroup_proliferation.services_pool %q does not exist in pools", cfg.ServicesPool)
		}
	}

	return nil
}

func validateResourceGroups(groups []ResourceGroupConfig) error {
	names := make(map[string]struct{}, len(groups))
	for i, group := range groups {
		prefix := fmt.Sprintf("resource_groups[%d]", i)
		if strings.TrimSpace(group.Name) == "" {
			return fmt.Errorf("%s.name cannot be empty", prefix)
		}
		if _, ok := names[group.Name]; ok {
			return fmt.Errorf("duplicate resource group name %q", group.Name)
		}
		names[group.Name] = struct{}{}
		if err := validateWriterReaderPair(prefix, group.WriterHostgroup, group.ReaderHostgroup); err != nil {
			return err
		}
	}
	return nil
}

func validateWriterReaderPair(prefix string, writer, reader int) error {
	if writer <= 0 || reader <= 0 {
		return fmt.Errorf("%s writer/reader hostgroups must be greater than zero", prefix)
	}
	if writer%2 == 0 {
		return fmt.Errorf("%s writer hostgroup must be odd", prefix)
	}
	if reader%2 != 0 {
		return fmt.Errorf("%s reader hostgroup must be even", prefix)
	}
	if reader != writer+1 {
		return fmt.Errorf("%s reader hostgroup must be writer+1", prefix)
	}
	return nil
}

func validateLBConfig(interfaces LBInterfacesConfig, mapping LBHostgroupMappingConfig) error {
	if strings.TrimSpace(interfaces.ReadWrite) == "" {
		return errors.New("lb_interfaces.read_write cannot be empty")
	}
	if strings.TrimSpace(interfaces.ReadOnly) == "" {
		return errors.New("lb_interfaces.read_only cannot be empty")
	}
	if strings.TrimSpace(interfaces.ReadWrite) == strings.TrimSpace(interfaces.ReadOnly) {
		return errors.New("lb_interfaces read_write and read_only must differ")
	}
	if err := validateWriterReaderPair("lb_hostgroup_mapping", mapping.ReadWrite, mapping.ReadOnly); err != nil {
		return err
	}
	return nil
}

func validateFrontendLimits(cfg FrontendLimitsConfig) error {
	if cfg.DefaultMaxConnections <= 0 {
		return errors.New("frontend_limits.default_max_connections must be greater than zero")
	}
	for i, rule := range cfg.RegexRules {
		prefix := fmt.Sprintf("frontend_limits.regex_rules[%d]", i)
		if strings.TrimSpace(rule.Pattern) == "" {
			return fmt.Errorf("%s.pattern cannot be empty", prefix)
		}
		if _, err := regexp.Compile(rule.Pattern); err != nil {
			return fmt.Errorf("%s.pattern is invalid: %w", prefix, err)
		}
		if rule.MaxConnections <= 0 {
			return fmt.Errorf("%s.max_connections must be greater than zero", prefix)
		}
		if rule.DefaultHostgroup <= 0 {
			return fmt.Errorf("%s.default_hostgroup must be greater than zero", prefix)
		}
	}
	return nil
}

func validateUserSync(cfg UserSyncConfig) error {
	_ = cfg.WriterPriority
	return nil
}

func validateServerSync(cfg ServerSyncConfig) error {
	if cfg.DisappearanceTTL < 0 {
		return errors.New("server_sync.disappearance_ttl cannot be negative")
	}
	return nil
}

func validateSyncIntervals(cfg SyncIntervalsConfig) error {
	if cfg.ServiceWatchFallback <= 0 {
		return errors.New("sync_intervals.service_watch_fallback must be greater than zero")
	}
	if cfg.UserSync <= 0 {
		return errors.New("sync_intervals.user_sync must be greater than zero")
	}
	if cfg.FullReconcile <= 0 {
		return errors.New("sync_intervals.full_reconcile must be greater than zero")
	}
	return nil
}

func validateHealthConfig(cfg HealthConfig) error {
	if cfg.ConfigStalenessThreshold <= 0 {
		return errors.New("health.config_staleness_threshold must be greater than zero")
	}
	for i, probe := range cfg.QueryProbes {
		prefix := fmt.Sprintf("health.query_probes[%d]", i)
		if strings.TrimSpace(probe.Name) == "" {
			return fmt.Errorf("%s.name cannot be empty", prefix)
		}
		target := strings.TrimSpace(strings.ToLower(probe.Target))
		if target != "read_write" && target != "read_only" {
			return fmt.Errorf("%s.target must be read_write or read_only", prefix)
		}
		if strings.TrimSpace(probe.Query) == "" {
			return fmt.Errorf("%s.query cannot be empty", prefix)
		}
		if probe.Timeout <= 0 {
			return fmt.Errorf("%s.timeout must be greater than zero", prefix)
		}
	}
	return nil
}

func validatePromotionConfig(cfg PromotionConfig) error {
	modules := []struct {
		name   string
		module PromotionModuleConfig
	}{
		{name: "promote.modules.mysql_servers", module: cfg.Modules.MySQLServers},
		{name: "promote.modules.mysql_replication_hostgroups", module: cfg.Modules.MySQLReplicationHostgroups},
		{name: "promote.modules.mysql_hostgroup_attributes", module: cfg.Modules.MySQLHostgroupAttributes},
		{name: "promote.modules.mysql_users", module: cfg.Modules.MySQLUsers},
		{name: "promote.modules.mysql_query_rules", module: cfg.Modules.MySQLQueryRules},
	}
	for _, entry := range modules {
		if err := validatePromotionModuleConfig(entry.name, entry.module); err != nil {
			return err
		}
	}
	return nil
}

func validatePromotionModuleConfig(name string, cfg PromotionModuleConfig) error {
	if !cfg.Enabled && (cfg.LoadToRuntime || cfg.SaveToDisk) {
		return fmt.Errorf("%s cannot set load_to_runtime/save_to_disk when enabled=false", name)
	}
	return nil
}

func redactDSN(raw string) string {
	if raw == "" {
		return ""
	}
	at := strings.LastIndex(raw, "@")
	if at == -1 {
		return "***"
	}
	return "***" + raw[at:]
}

func redactToken(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	return "***"
}

func envOrDefault(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}

func envIntOrDefault(key string, fallback int) int {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return parsed
}

func envBoolOrDefault(key string, fallback bool) bool {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return fallback
	}
	return parsed
}

func envDurationOrDefault(key string, fallback time.Duration) time.Duration {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return fallback
	}
	return parsed
}
