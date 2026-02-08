package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/joshdurbin/proxysql-agent/internal/config"
	"github.com/joshdurbin/proxysql-agent/internal/logging"
	"github.com/joshdurbin/proxysql-agent/internal/modes"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

type flagType string

const (
	flagString   flagType = "string"
	flagBool     flagType = "bool"
	flagInt      flagType = "int"
	flagDuration flagType = "duration"
)

type flagBinding struct {
	name     string
	key      string
	typeName flagType
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := newRootCommand(ctx).Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func newRootCommand(ctx context.Context) *cobra.Command {
	var configPath string

	root := &cobra.Command{
		Use:           "proxysql-agent",
		Short:         "ProxySQL agent",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.PersistentFlags().StringVar(&configPath, "config", "", "Path to YAML config file")

	root.AddCommand(newModeCommand(ctx, config.ModeAgent, &configPath))
	root.AddCommand(newModeCommand(ctx, config.ModeStats, &configPath))
	root.AddCommand(newValidateConfigCommand(&configPath))
	root.AddCommand(newDryRunCommand(&configPath))
	root.AddCommand(newSampleConfigCommand())

	return root
}

func newModeCommand(ctx context.Context, mode config.Mode, configPath *string) *cobra.Command {
	bindings := make([]flagBinding, 0, 32)

	cmd := &cobra.Command{
		Use:   string(mode),
		Short: fmt.Sprintf("Run %s mode", mode),
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := loadConfigForCommand(cmd, mode, strings.TrimSpace(*configPath), bindings)
			if err != nil {
				return err
			}

			logger, err := logging.New(cfg.LogLevel, string(cfg.Mode))
			if err != nil {
				return err
			}
			logger.Info().Any("config", cfg.Redacted()).Msg("configuration loaded")

			switch mode {
			case config.ModeAgent:
				return modes.RunAgent(ctx, cfg, logger)
			case config.ModeStats:
				return modes.RunStats(ctx, cfg, logger)
			default:
				return fmt.Errorf("unsupported mode: %s", mode)
			}
		},
	}

	addCommonConfigFlags(cmd.Flags(), &bindings)
	return cmd
}

func newValidateConfigCommand(configPath *string) *cobra.Command {
	bindings := make([]flagBinding, 0, 32)
	var modeRaw string

	cmd := &cobra.Command{
		Use:   "validate-config",
		Short: "Validate effective configuration",
		RunE: func(cmd *cobra.Command, _ []string) error {
			mode, err := config.ParseMode(modeRaw)
			if err != nil {
				return err
			}

			cfg, err := loadConfigForCommand(cmd, mode, strings.TrimSpace(*configPath), bindings)
			if err != nil {
				return err
			}

			encoded, err := json.MarshalIndent(cfg.Redacted(), "", "  ")
			if err != nil {
				return err
			}

			fmt.Println("configuration valid")
			fmt.Println(string(encoded))
			return nil
		},
	}

	cmd.Flags().StringVar(&modeRaw, "mode", string(config.ModeAgent), "mode to validate: agent or stats")
	addCommonConfigFlags(cmd.Flags(), &bindings)
	return cmd
}

func newDryRunCommand(configPath *string) *cobra.Command {
	bindings := make([]flagBinding, 0, 32)
	var modeRaw string

	cmd := &cobra.Command{
		Use:   "dry-run",
		Short: "Load and print effective configuration without starting services",
		RunE: func(cmd *cobra.Command, _ []string) error {
			mode, err := config.ParseMode(modeRaw)
			if err != nil {
				return err
			}

			cfg, err := loadConfigForCommand(cmd, mode, strings.TrimSpace(*configPath), bindings)
			if err != nil {
				return err
			}

			logger, err := logging.New(cfg.LogLevel, string(cfg.Mode))
			if err != nil {
				return err
			}
			logger.Info().Any("config", cfg.Redacted()).Msg("dry-run configuration loaded")
			return nil
		},
	}

	cmd.Flags().StringVar(&modeRaw, "mode", string(config.ModeAgent), "mode to dry-run: agent or stats")
	addCommonConfigFlags(cmd.Flags(), &bindings)
	return cmd
}

func newSampleConfigCommand() *cobra.Command {
	var modeRaw string
	var outputPath string
	var overwrite bool

	cmd := &cobra.Command{
		Use:   "sample-config",
		Short: "Write a sample configuration file to disk",
		RunE: func(_ *cobra.Command, _ []string) error {
			mode, err := config.ParseMode(modeRaw)
			if err != nil {
				return err
			}

			outputPath = strings.TrimSpace(outputPath)
			if outputPath == "" {
				return errors.New("output path cannot be empty")
			}

			if err := config.WriteSampleFile(outputPath, mode, overwrite); err != nil {
				return err
			}

			fmt.Printf("sample config written to %s\n", outputPath)
			return nil
		},
	}

	cmd.Flags().StringVar(&modeRaw, "mode", string(config.ModeAgent), "mode to generate sample for: agent or stats")
	cmd.Flags().StringVar(&outputPath, "output", "proxysql-agent.sample.yaml", "output path for sample YAML file")
	cmd.Flags().BoolVar(&overwrite, "overwrite", false, "overwrite output file if it already exists")
	return cmd
}

func addCommonConfigFlags(flags *pflag.FlagSet, bindings *[]flagBinding) {
	flags.String("cluster-name", "", "Cluster name (for example db-store-1)")
	bind(bindings, "cluster-name", "cluster_name", flagString)

	flags.String("upstream-service", "", "Consul upstream service to monitor")
	bind(bindings, "upstream-service", "upstream_service", flagString)

	flags.String("http-addr", "", "HTTP bind address for health/readiness endpoints")
	bind(bindings, "http-addr", "http_addr", flagString)

	flags.String("log-level", "", "Log level (debug, info, warn, error)")
	bind(bindings, "log-level", "log_level", flagString)

	flags.Bool("consul-enabled", false, "Enable Consul watchers")
	bind(bindings, "consul-enabled", "consul.enabled", flagBool)

	flags.String("consul-http-addr", "", "Consul HTTP address (host:port)")
	bind(bindings, "consul-http-addr", "consul.address", flagString)

	flags.String("consul-token", "", "Consul ACL token")
	bind(bindings, "consul-token", "consul.token", flagString)

	flags.String("consul-datacenter", "", "Consul datacenter")
	bind(bindings, "consul-datacenter", "consul.datacenter", flagString)

	flags.String("consul-agent-service-name", "", "Consul service name for proxysql-agent self registration")
	bind(bindings, "consul-agent-service-name", "consul.agent_service_name", flagString)

	flags.String("consul-agent-peer-service", "", "Consul service name to watch for proxysql-agent peers")
	bind(bindings, "consul-agent-peer-service", "consul.agent_peer_service", flagString)

	flags.String("consul-agent-service-id", "", "Consul service ID for proxysql-agent self registration")
	bind(bindings, "consul-agent-service-id", "consul.agent_service_id", flagString)

	flags.String("consul-agent-service-address", "", "Consul service address for proxysql-agent self registration")
	bind(bindings, "consul-agent-service-address", "consul.agent_service_address", flagString)

	flags.Int("consul-agent-service-port", 0, "Consul service port for proxysql-agent self registration (0 uses http_addr port)")
	bind(bindings, "consul-agent-service-port", "consul.agent_service_port", flagInt)

	flags.String("consul-agent-service-check-path", "", "HTTP path for Consul health check registration")
	bind(bindings, "consul-agent-service-check-path", "consul.agent_service_check_path", flagString)

	flags.String("consul-agent-prometheus-path", "", "HTTP path exposed for Prometheus scraping tags")
	bind(bindings, "consul-agent-prometheus-path", "consul.agent_prometheus_path", flagString)

	flags.Duration("consul-wait-time", 0, "Consul blocking query wait time")
	bind(bindings, "consul-wait-time", "consul.wait_time", flagDuration)

	flags.Duration("consul-error-backoff", 0, "Consul retry backoff after watch errors")
	bind(bindings, "consul-error-backoff", "consul.error_backoff", flagDuration)

	flags.Duration("consul-agent-check-interval", 0, "Consul health check interval for proxysql-agent service registration")
	bind(bindings, "consul-agent-check-interval", "consul.agent_check_interval", flagDuration)

	flags.Duration("consul-agent-check-timeout", 0, "Consul health check timeout for proxysql-agent service registration")
	bind(bindings, "consul-agent-check-timeout", "consul.agent_check_timeout", flagDuration)

	flags.Duration("consul-agent-deregister-after", 0, "Consul deregistration timeout for proxysql-agent service registration")
	bind(bindings, "consul-agent-deregister-after", "consul.agent_deregister_after", flagDuration)

	flags.String("mysql-source-dsn-template", "", "MySQL source DSN template (must include %s host and %d port)")
	bind(bindings, "mysql-source-dsn-template", "mysql_source.dsn_template", flagString)

	flags.Duration("mysql-source-operation-timeout", 0, "MySQL source operation timeout")
	bind(bindings, "mysql-source-operation-timeout", "mysql_source.operation_timeout", flagDuration)

	flags.Bool("readiness-require-sql", false, "Mark readiness unhealthy if SQL is disconnected")
	bind(bindings, "readiness-require-sql", "readiness_require_sql", flagBool)

	flags.Bool("dry-run-enabled", false, "Enable dry-run behavior")
	bind(bindings, "dry-run-enabled", "dry_run", flagBool)

	flags.String("query-cache-prefix", "", "Consul KV prefix for query cache policy")
	bind(bindings, "query-cache-prefix", "query_cache_prefix", flagString)

	flags.Bool("promote-save-to-disk", false, "Save ProxySQL config to disk after successful apply")
	bind(bindings, "promote-save-to-disk", "promote.save_to_disk", flagBool)

	flags.String("proxysql-admin-dsn", "", "ProxySQL admin DSN")
	bind(bindings, "proxysql-admin-dsn", "sql.dsn", flagString)

	flags.String("sql-driver", "", "SQL driver")
	bind(bindings, "sql-driver", "sql.driver", flagString)

	flags.Int("sql-max-open-conns", 0, "SQL max open connections")
	bind(bindings, "sql-max-open-conns", "sql.max_open_conns", flagInt)

	flags.Int("sql-max-idle-conns", 0, "SQL max idle connections")
	bind(bindings, "sql-max-idle-conns", "sql.max_idle_conns", flagInt)

	flags.Duration("sql-conn-max-lifetime", 0, "SQL connection max lifetime")
	bind(bindings, "sql-conn-max-lifetime", "sql.conn_max_lifetime", flagDuration)

	flags.Duration("sql-operation-timeout", 0, "SQL operation timeout")
	bind(bindings, "sql-operation-timeout", "sql.operation_timeout", flagDuration)

	flags.Int("sql-max-retries", 0, "SQL retries per operation")
	bind(bindings, "sql-max-retries", "resilience.proxysql.max_retries", flagInt)

	flags.Duration("sql-initial-backoff", 0, "SQL initial retry backoff")
	bind(bindings, "sql-initial-backoff", "resilience.proxysql.initial_backoff", flagDuration)

	flags.Duration("sql-max-backoff", 0, "SQL max retry backoff")
	bind(bindings, "sql-max-backoff", "resilience.proxysql.max_backoff", flagDuration)

	flags.Duration("sql-jitter", 0, "SQL retry jitter")
	bind(bindings, "sql-jitter", "resilience.proxysql.jitter", flagDuration)

	flags.Duration("sql-ping-interval", 0, "SQL background ping interval")
	bind(bindings, "sql-ping-interval", "resilience.proxysql.ping_interval", flagDuration)

	flags.Duration("user-retention-ttl", 0, "User retention ttl")
	bind(bindings, "user-retention-ttl", "user_sync.retention_ttl", flagDuration)

	flags.String("user-state-db-path", "", "Path to user retention sqlite db")
	bind(bindings, "user-state-db-path", "user_sync.state_db_path", flagString)

	flags.Bool("user-writer-priority", false, "Prefer active writer for user source")
	bind(bindings, "user-writer-priority", "user_sync.writer_priority", flagBool)

	flags.Duration("server-disappearance-ttl", 0, "Grace period before deleting disappeared mysql_servers entries")
	bind(bindings, "server-disappearance-ttl", "server_sync.disappearance_ttl", flagDuration)

	flags.Duration("health-config-staleness-threshold", 0, "Config staleness threshold for health checks")
	bind(bindings, "health-config-staleness-threshold", "health.config_staleness_threshold", flagDuration)
}

func bind(bindings *[]flagBinding, name, key string, kind flagType) {
	*bindings = append(*bindings, flagBinding{name: name, key: key, typeName: kind})
}

func loadConfigForCommand(cmd *cobra.Command, mode config.Mode, configPath string, bindings []flagBinding) (config.Config, error) {
	vp := viper.New()
	vp.SetEnvPrefix("PROXYSQL_AGENT")
	vp.SetEnvKeyReplacer(strings.NewReplacer(".", "_", "-", "_"))
	vp.AutomaticEnv()

	if configPath != "" {
		vp.SetConfigFile(configPath)
		if err := vp.ReadInConfig(); err != nil {
			return config.Config{}, fmt.Errorf("read config file %q: %w", configPath, err)
		}
	}

	if err := applyChangedFlags(cmd, vp, bindings); err != nil {
		return config.Config{}, err
	}

	cfg, err := config.Load(mode, configPath, vp)
	if err != nil {
		return config.Config{}, err
	}
	return cfg, nil
}

func applyChangedFlags(cmd *cobra.Command, vp *viper.Viper, bindings []flagBinding) error {
	for _, binding := range bindings {
		flag := cmd.Flags().Lookup(binding.name)
		if flag == nil {
			flag = cmd.InheritedFlags().Lookup(binding.name)
		}
		if flag == nil {
			return fmt.Errorf("missing expected flag %q", binding.name)
		}
		if !flag.Changed {
			continue
		}

		switch binding.typeName {
		case flagString:
			value, err := cmd.Flags().GetString(binding.name)
			if err != nil {
				return err
			}
			vp.Set(binding.key, value)
		case flagBool:
			value, err := cmd.Flags().GetBool(binding.name)
			if err != nil {
				return err
			}
			vp.Set(binding.key, value)
		case flagInt:
			value, err := cmd.Flags().GetInt(binding.name)
			if err != nil {
				return err
			}
			vp.Set(binding.key, value)
		case flagDuration:
			value, err := cmd.Flags().GetDuration(binding.name)
			if err != nil {
				return err
			}
			vp.Set(binding.key, value)
		default:
			return errors.New("unknown flag binding type")
		}
	}
	return nil
}
