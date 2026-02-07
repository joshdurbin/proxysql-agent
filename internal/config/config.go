package config

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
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
	MaxRetries     int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	Jitter         time.Duration
	PingInterval   time.Duration
}

type SQLConfig struct {
	Enabled          bool
	Driver           string
	DSN              string
	MaxOpenConns     int
	MaxIdleConns     int
	ConnMaxLifetime  time.Duration
	OperationTimeout time.Duration
	Retry            SQLRetryConfig
}

type Config struct {
	Mode                Mode
	HTTPAddr            string
	LogLevel            string
	ReadinessRequireSQL bool
	SQL                 SQLConfig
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
		HTTPAddr:            envOrDefault("PROXYSQL_AGENT_HTTP_ADDR", ":8080"),
		LogLevel:            envOrDefault("PROXYSQL_AGENT_LOG_LEVEL", "info"),
		ReadinessRequireSQL: envBoolOrDefault("PROXYSQL_AGENT_READINESS_REQUIRE_SQL", false),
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
	}

	if strings.TrimSpace(cfg.SQL.DSN) != "" {
		cfg.SQL.Enabled = true
	}

	return cfg
}

func Load(mode Mode, args []string) (Config, error) {
	cfg := Default(mode)

	fs := flag.NewFlagSet(string(mode), flag.ContinueOnError)
	fs.StringVar(&cfg.HTTPAddr, "http-addr", cfg.HTTPAddr, "HTTP bind address for health/readiness endpoints")
	fs.StringVar(&cfg.LogLevel, "log-level", cfg.LogLevel, "Log level (debug, info, warn, error)")
	fs.BoolVar(&cfg.ReadinessRequireSQL, "readiness-require-sql", cfg.ReadinessRequireSQL, "Mark readiness unhealthy when SQL is disconnected")

	fs.StringVar(&cfg.SQL.Driver, "sql-driver", cfg.SQL.Driver, "SQL driver name")
	fs.StringVar(&cfg.SQL.DSN, "proxysql-admin-dsn", cfg.SQL.DSN, "ProxySQL admin DSN")
	fs.IntVar(&cfg.SQL.MaxOpenConns, "sql-max-open-conns", cfg.SQL.MaxOpenConns, "SQL max open connections")
	fs.IntVar(&cfg.SQL.MaxIdleConns, "sql-max-idle-conns", cfg.SQL.MaxIdleConns, "SQL max idle connections")
	fs.DurationVar(&cfg.SQL.ConnMaxLifetime, "sql-conn-max-lifetime", cfg.SQL.ConnMaxLifetime, "SQL connection max lifetime")
	fs.DurationVar(&cfg.SQL.OperationTimeout, "sql-operation-timeout", cfg.SQL.OperationTimeout, "SQL operation timeout")
	fs.IntVar(&cfg.SQL.Retry.MaxRetries, "sql-max-retries", cfg.SQL.Retry.MaxRetries, "SQL retries per operation")
	fs.DurationVar(&cfg.SQL.Retry.InitialBackoff, "sql-initial-backoff", cfg.SQL.Retry.InitialBackoff, "SQL initial retry backoff")
	fs.DurationVar(&cfg.SQL.Retry.MaxBackoff, "sql-max-backoff", cfg.SQL.Retry.MaxBackoff, "SQL max retry backoff")
	fs.DurationVar(&cfg.SQL.Retry.Jitter, "sql-jitter", cfg.SQL.Retry.Jitter, "SQL retry jitter")
	fs.DurationVar(&cfg.SQL.Retry.PingInterval, "sql-ping-interval", cfg.SQL.Retry.PingInterval, "SQL background ping interval")

	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}

	cfg.SQL.DSN = strings.TrimSpace(cfg.SQL.DSN)
	cfg.SQL.Enabled = cfg.SQL.DSN != ""

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func (c Config) Validate() error {
	if c.Mode != ModeAgent && c.Mode != ModeStats {
		return fmt.Errorf("invalid mode %q", c.Mode)
	}
	if strings.TrimSpace(c.HTTPAddr) == "" {
		return errors.New("http-addr cannot be empty")
	}
	if strings.TrimSpace(c.LogLevel) == "" {
		return errors.New("log-level cannot be empty")
	}

	if c.SQL.Enabled {
		if strings.TrimSpace(c.SQL.Driver) == "" {
			return errors.New("sql-driver cannot be empty when SQL is enabled")
		}
		if strings.TrimSpace(c.SQL.DSN) == "" {
			return errors.New("proxysql-admin-dsn cannot be empty when SQL is enabled")
		}
	}

	if c.SQL.MaxOpenConns < 0 || c.SQL.MaxIdleConns < 0 {
		return errors.New("sql connection counts cannot be negative")
	}
	if c.SQL.OperationTimeout <= 0 {
		return errors.New("sql-operation-timeout must be greater than zero")
	}
	if c.SQL.ConnMaxLifetime < 0 {
		return errors.New("sql-conn-max-lifetime cannot be negative")
	}
	if c.SQL.Retry.MaxRetries < 0 {
		return errors.New("sql-max-retries cannot be negative")
	}
	if c.SQL.Retry.InitialBackoff <= 0 || c.SQL.Retry.MaxBackoff <= 0 || c.SQL.Retry.PingInterval <= 0 {
		return errors.New("sql retry and ping intervals must be greater than zero")
	}
	if c.SQL.Retry.MaxBackoff < c.SQL.Retry.InitialBackoff {
		return errors.New("sql-max-backoff must be greater than or equal to sql-initial-backoff")
	}
	if c.SQL.Retry.Jitter < 0 {
		return errors.New("sql-jitter cannot be negative")
	}

	return nil
}

func (c Config) Redacted() map[string]any {
	maskedDSN := ""
	if c.SQL.DSN != "" {
		maskedDSN = redactDSN(c.SQL.DSN)
	}

	return map[string]any{
		"mode":                  c.Mode,
		"http_addr":             c.HTTPAddr,
		"log_level":             c.LogLevel,
		"readiness_require_sql": c.ReadinessRequireSQL,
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
