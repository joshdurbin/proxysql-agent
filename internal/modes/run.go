package modes

import (
	"context"
	"time"

	"github.com/joshdurbin/proxysql-agent/internal/config"
	"github.com/joshdurbin/proxysql-agent/internal/httpserver"
	"github.com/joshdurbin/proxysql-agent/internal/sqlclient"
	"github.com/rs/zerolog"
)

type probeProvider struct {
	mode          config.Mode
	started       time.Time
	requireSQL    bool
	sqlConfigured bool
	sqlClient     *sqlclient.Client
}

func (p *probeProvider) ProbeState() httpserver.ProbeState {
	healthy := true
	ready := true

	details := map[string]any{
		"mode":     p.mode,
		"uptime":   time.Since(p.started).String(),
		"sql_used": p.sqlConfigured,
	}

	if !p.sqlConfigured {
		details["proxysql_sql_connected"] = false
		details["readiness_require_sql"] = p.requireSQL
		if p.requireSQL {
			healthy = false
			ready = false
		}
		return httpserver.ProbeState{Healthy: healthy, Ready: ready, Details: details}
	}

	connected := p.sqlClient != nil && p.sqlClient.Connected()
	details["proxysql_sql_connected"] = connected
	details["readiness_require_sql"] = p.requireSQL

	if !connected {
		healthy = false
		if p.requireSQL {
			ready = false
		}
	}

	return httpserver.ProbeState{Healthy: healthy, Ready: ready, Details: details}
}

func run(ctx context.Context, cfg config.Config, logger zerolog.Logger) error {
	provider := &probeProvider{
		mode:          cfg.Mode,
		started:       time.Now().UTC(),
		requireSQL:    cfg.ReadinessRequireSQL,
		sqlConfigured: cfg.SQL.Enabled,
	}

	if cfg.SQL.Enabled {
		sqlCfg := sqlclient.Config{
			Driver:           cfg.SQL.Driver,
			DSN:              cfg.SQL.DSN,
			MaxOpenConns:     cfg.SQL.MaxOpenConns,
			MaxIdleConns:     cfg.SQL.MaxIdleConns,
			ConnMaxLifetime:  cfg.SQL.ConnMaxLifetime,
			OperationTimeout: cfg.SQL.OperationTimeout,
			Retry: sqlclient.RetryConfig{
				MaxRetries:     cfg.SQL.Retry.MaxRetries,
				InitialBackoff: cfg.SQL.Retry.InitialBackoff,
				MaxBackoff:     cfg.SQL.Retry.MaxBackoff,
				Jitter:         cfg.SQL.Retry.Jitter,
				PingInterval:   cfg.SQL.Retry.PingInterval,
			},
		}

		sqlLogger := logger.With().Str("component", "sqlclient").Logger()
		client, err := sqlclient.New(sqlCfg, sqlLogger)
		if err != nil {
			return err
		}
		provider.sqlClient = client
		client.Start(ctx)
	}

	httpLogger := logger.With().Str("component", "httpserver").Logger()
	server := httpserver.New(cfg.HTTPAddr, string(cfg.Mode), provider, httpLogger)

	err := server.Run(ctx)
	if provider.sqlClient != nil {
		if closeErr := provider.sqlClient.Close(); closeErr != nil {
			logger.Warn().Err(closeErr).Msg("sql close during shutdown failed")
		}
	}
	if err != nil {
		return err
	}

	logger.Info().Msg("mode exited cleanly")
	return nil
}
