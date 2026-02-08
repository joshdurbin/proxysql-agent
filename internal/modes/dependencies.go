package modes

import (
	"fmt"

	"github.com/joshdurbin/proxysql-agent/internal/config"
	agentmetrics "github.com/joshdurbin/proxysql-agent/internal/metrics"
	"github.com/joshdurbin/proxysql-agent/internal/proxysql/promotion"
	"github.com/joshdurbin/proxysql-agent/internal/proxysql/repository"
	"github.com/joshdurbin/proxysql-agent/internal/sqlclient"
	"github.com/rs/zerolog"
	"github.com/samber/do"
)

type sqlDependencies struct {
	Client           sqlclient.Service
	TxRunner         *repository.SQLCTxRunner
	PromotionManager *promotion.Manager
}

func buildSQLDependencies(cfg config.Config, logger zerolog.Logger, metrics *agentmetrics.Collector) (*sqlDependencies, error) {
	injector := do.New()
	sqlCfg := buildSQLClientConfig(cfg, metrics)
	promotionCfg := buildPromotionConfig(cfg)
	sqlLogger := logger.With().Str("component", "sqlclient").Logger()
	promotionLogger := logger.With().Str("component", "promotion").Logger()

	do.Provide(injector, func(*do.Injector) (sqlclient.Service, error) {
		return sqlclient.New(sqlCfg, sqlLogger)
	})

	do.Provide(injector, func(i *do.Injector) (*repository.SQLCTxRunner, error) {
		client, err := do.Invoke[sqlclient.Service](i)
		if err != nil {
			return nil, fmt.Errorf("resolve sql client: %w", err)
		}
		return repository.NewSQLCTxRunner(client), nil
	})

	do.Provide(injector, func(i *do.Injector) (*promotion.Manager, error) {
		txRunner, err := do.Invoke[*repository.SQLCTxRunner](i)
		if err != nil {
			return nil, fmt.Errorf("resolve tx runner: %w", err)
		}
		manager, err := promotion.NewManager(txRunner, promotionCfg, promotionLogger, metrics)
		if err != nil {
			return nil, fmt.Errorf("build promotion manager: %w", err)
		}
		return manager, nil
	})

	client, err := do.Invoke[sqlclient.Service](injector)
	if err != nil {
		return nil, fmt.Errorf("resolve sql client: %w", err)
	}
	txRunner, err := do.Invoke[*repository.SQLCTxRunner](injector)
	if err != nil {
		return nil, fmt.Errorf("resolve tx runner: %w", err)
	}
	manager, err := do.Invoke[*promotion.Manager](injector)
	if err != nil {
		return nil, fmt.Errorf("resolve promotion manager: %w", err)
	}

	return &sqlDependencies{
		Client:           client,
		TxRunner:         txRunner,
		PromotionManager: manager,
	}, nil
}

func buildSQLClientConfig(cfg config.Config, observer sqlclient.Observer) sqlclient.Config {
	return sqlclient.Config{
		Driver:           cfg.SQL.Driver,
		DSN:              cfg.SQL.DSN,
		MaxOpenConns:     cfg.SQL.MaxOpenConns,
		MaxIdleConns:     cfg.SQL.MaxIdleConns,
		ConnMaxLifetime:  cfg.SQL.ConnMaxLifetime,
		OperationTimeout: cfg.SQL.OperationTimeout,
		Observer:         observer,
		Retry: sqlclient.RetryConfig{
			MaxRetries:     cfg.SQL.Retry.MaxRetries,
			InitialBackoff: cfg.SQL.Retry.InitialBackoff,
			MaxBackoff:     cfg.SQL.Retry.MaxBackoff,
			Jitter:         cfg.SQL.Retry.Jitter,
			PingInterval:   cfg.SQL.Retry.PingInterval,
		},
	}
}

func buildPromotionConfig(cfg config.Config) promotion.Config {
	promotionCfg := promotion.DefaultConfig()
	promotionCfg.SaveToDisk = cfg.Promote.SaveToDisk
	promotionCfg.DryRun = cfg.DryRun
	promotionCfg.Modules[promotion.ModuleMySQLServers] = promotion.ModulePolicy{
		Enabled:       cfg.Promote.Modules.MySQLServers.Enabled,
		LoadToRuntime: cfg.Promote.Modules.MySQLServers.LoadToRuntime,
		SaveToDisk:    cfg.Promote.Modules.MySQLServers.SaveToDisk,
	}
	promotionCfg.Modules[promotion.ModuleMySQLReplicationHostgroups] = promotion.ModulePolicy{
		Enabled:       cfg.Promote.Modules.MySQLReplicationHostgroups.Enabled,
		LoadToRuntime: cfg.Promote.Modules.MySQLReplicationHostgroups.LoadToRuntime,
		SaveToDisk:    cfg.Promote.Modules.MySQLReplicationHostgroups.SaveToDisk,
	}
	promotionCfg.Modules[promotion.ModuleMySQLHostgroupAttributes] = promotion.ModulePolicy{
		Enabled:       cfg.Promote.Modules.MySQLHostgroupAttributes.Enabled,
		LoadToRuntime: cfg.Promote.Modules.MySQLHostgroupAttributes.LoadToRuntime,
		SaveToDisk:    cfg.Promote.Modules.MySQLHostgroupAttributes.SaveToDisk,
	}
	promotionCfg.Modules[promotion.ModuleMySQLUsers] = promotion.ModulePolicy{
		Enabled:       cfg.Promote.Modules.MySQLUsers.Enabled,
		LoadToRuntime: cfg.Promote.Modules.MySQLUsers.LoadToRuntime,
		SaveToDisk:    cfg.Promote.Modules.MySQLUsers.SaveToDisk,
	}
	promotionCfg.Modules[promotion.ModuleMySQLQueryRules] = promotion.ModulePolicy{
		Enabled:       cfg.Promote.Modules.MySQLQueryRules.Enabled,
		LoadToRuntime: cfg.Promote.Modules.MySQLQueryRules.LoadToRuntime,
		SaveToDisk:    cfg.Promote.Modules.MySQLQueryRules.SaveToDisk,
	}
	return promotionCfg
}
