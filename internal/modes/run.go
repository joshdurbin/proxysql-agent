package modes

import (
	"context"
	"time"

	"github.com/joshdurbin/proxysql-agent/internal/config"
	consulwatch "github.com/joshdurbin/proxysql-agent/internal/consul"
	"github.com/joshdurbin/proxysql-agent/internal/httpserver"
	"github.com/joshdurbin/proxysql-agent/internal/mysqlsource"
	"github.com/joshdurbin/proxysql-agent/internal/proxysql/promotion"
	"github.com/joshdurbin/proxysql-agent/internal/proxysql/repository"
	queryrulesreconcile "github.com/joshdurbin/proxysql-agent/internal/reconcile/queryrules"
	serversreconcile "github.com/joshdurbin/proxysql-agent/internal/reconcile/servers"
	usersreconcile "github.com/joshdurbin/proxysql-agent/internal/reconcile/users"
	"github.com/joshdurbin/proxysql-agent/internal/sqlclient"
	"github.com/rs/zerolog"
)

type probeProvider struct {
	mode           config.Mode
	started        time.Time
	requireSQL     bool
	sqlConfigured  bool
	promotionReady bool
	consulEnabled  bool
	sqlClient      *sqlclient.Client
}

func (p *probeProvider) ProbeState() httpserver.ProbeState {
	healthy := true
	ready := true

	details := map[string]any{
		"mode":            p.mode,
		"uptime":          time.Since(p.started).String(),
		"sql_used":        p.sqlConfigured,
		"promotion_ready": p.promotionReady,
		"consul_enabled":  p.consulEnabled,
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
		consulEnabled: cfg.Mode == config.ModeAgent && cfg.Consul.Enabled,
	}
	var promotionManager *promotion.Manager
	var txRunner *repository.SQLCTxRunner
	var userStateStore *usersreconcile.StateStore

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

		promotionCfg := promotion.DefaultConfig()
		promotionCfg.SaveToDisk = cfg.Promote.SaveToDisk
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

		promotionLogger := logger.With().Str("component", "promotion").Logger()
		txRunner = repository.NewSQLCTxRunner(client)
		manager, err := promotion.NewManager(txRunner, promotionCfg, promotionLogger)
		if err != nil {
			return err
		}
		promotionManager = manager
		provider.promotionReady = true
	}

	if cfg.Mode == config.ModeAgent && cfg.Consul.Enabled {
		consulLogger := logger.With().Str("component", "consul").Logger()
		consulClient, err := consulwatch.NewClient(consulwatch.Config{
			Address:      cfg.Consul.Address,
			Token:        cfg.Consul.Token,
			Datacenter:   cfg.Consul.Datacenter,
			WaitTime:     cfg.Consul.WaitTime,
			ErrorBackoff: cfg.Consul.ErrorBackoff,
		}, consulLogger)
		if err != nil {
			return err
		}

		var topologyProbe *mysqlsource.TopologyProbe
		if cfg.MySQLSource.DSNTemplate != "" {
			topologyChecker, err := mysqlsource.NewSQLSuperReadOnlyChecker(mysqlsource.SQLSuperReadOnlyCheckerConfig{
				DSNTemplate:      cfg.MySQLSource.DSNTemplate,
				OperationTimeout: cfg.MySQLSource.OperationTimeout,
			}, logger.With().Str("component", "mysqlsource").Logger())
			if err != nil {
				return err
			}
			probe, err := mysqlsource.NewTopologyProbe(topologyChecker, logger.With().Str("component", "topology-probe").Logger())
			if err != nil {
				return err
			}
			topologyProbe = probe
		}

		var serverReconciler *serversreconcile.Reconciler
		if txRunner != nil && promotionManager != nil {
			reconciler, err := serversreconcile.NewReconciler(txRunner, promotionManager, logger.With().Str("component", "server-reconciler").Logger())
			if err != nil {
				return err
			}
			serverReconciler = reconciler
		}

		var userReconciler *usersreconcile.Reconciler
		if txRunner != nil && promotionManager != nil && cfg.MySQLSource.DSNTemplate != "" {
			policy, err := usersreconcile.BuildPolicy(cfg)
			if err != nil {
				return err
			}
			store, err := usersreconcile.NewStateStore(cfg.UserSync.StateDBPath)
			if err != nil {
				return err
			}
			userStateStore = store

			source, err := usersreconcile.NewMySQLSource(
				cfg.MySQLSource.DSNTemplate,
				cfg.MySQLSource.OperationTimeout,
				topologyProbe,
				logger.With().Str("component", "mysql-user-source").Logger(),
			)
			if err != nil {
				return err
			}

			reconciler, err := usersreconcile.NewReconciler(
				txRunner,
				promotionManager,
				source,
				store,
				policy,
				logger.With().Str("component", "user-reconciler").Logger(),
			)
			if err != nil {
				return err
			}
			userReconciler = reconciler
		}

		var queryRulesReconciler *queryrulesreconcile.Reconciler
		if txRunner != nil && promotionManager != nil {
			reconciler, err := queryrulesreconcile.NewReconciler(
				txRunner,
				promotionManager,
				logger.With().Str("component", "query-rule-reconciler").Logger(),
			)
			if err != nil {
				return err
			}
			queryRulesReconciler = reconciler
		}

		watcher := consulClient.NewWatcher()
		serviceChanges := make(chan consulwatch.ServiceChange, 4)
		kvChanges := make(chan consulwatch.KVChange, 4)

		go watcher.WatchService(ctx, cfg.UpstreamService, consulwatch.WatchConfig{}, serviceChanges)
		go watcher.WatchKVPrefix(ctx, cfg.QueryCachePrefix, consulwatch.WatchConfig{}, kvChanges)

		go func() {
			var userSyncTicker *time.Ticker
			var userSyncCh <-chan time.Time
			if userReconciler != nil {
				userSyncTicker = time.NewTicker(cfg.SyncIntervals.UserSync)
				userSyncCh = userSyncTicker.C
				defer userSyncTicker.Stop()
			}

			latestMySQLNodes := make([]mysqlsource.Node, 0)
			runUserSync := func(trigger string) {
				if userReconciler == nil {
					return
				}
				if len(latestMySQLNodes) == 0 {
					consulLogger.Warn().Str("trigger", trigger).Msg("skipping user sync: no mysql nodes discovered yet")
					return
				}

				summary, err := userReconciler.Reconcile(ctx, latestMySQLNodes)
				if err != nil {
					consulLogger.Error().Err(err).Str("trigger", trigger).Msg("user reconcile failed")
					return
				}
				consulLogger.Info().
					Str("trigger", trigger).
					Str("source_node", summary.SourceNode).
					Int("source_users", summary.SourceUsers).
					Int("upserts", summary.Upserts).
					Int("deletes", summary.Deletes).
					Msg("user reconcile completed")
			}

			topologyBootstrapped := false
			for {
				select {
				case <-ctx.Done():
					return
				case change := <-serviceChanges:
					latestMySQLNodes = consulNodesToMySQLSource(change.Nodes)

					eventLogger := consulLogger.With().
						Str("watch", "service").
						Str("service", change.Service).
						Uint64("index", change.Index).
						Int("node_count", len(change.Nodes)).
						Int("metadata_issue_count", len(change.MetadataIssues)).
						Logger()
					if len(change.MetadataIssues) > 0 {
						eventLogger.Warn().Strs("issues", change.MetadataIssues).Msg("received service change with metadata validation issues")
					} else {
						eventLogger.Info().Msg("received service change event")
					}

					if topologyProbe != nil && !topologyBootstrapped {
						nodes := consulNodesToMySQLSource(change.Nodes)
						if len(nodes) == 0 {
							consulLogger.Warn().Msg("skipping topology probe: no valid nodes discovered from consul service update")
							continue
						}
						result, err := topologyProbe.Probe(ctx, nodes)
						if err != nil {
							consulLogger.Warn().Err(err).Msg("initial topology probe failed; will retry on next service change")
							continue
						}
						logEntry := consulLogger.Info().
							Str("writer", result.Writer.Key()).
							Int("reader_count", len(result.Readers))
						if result.FallbackReason != "" {
							logEntry = consulLogger.Warn().
								Str("writer", result.Writer.Key()).
								Int("reader_count", len(result.Readers)).
								Str("fallback_reason", result.FallbackReason)
						}
						logEntry.Msg("initial topology probe completed")
						topologyBootstrapped = true
					}

					if serverReconciler != nil {
						desired, err := serversreconcile.BuildDesiredState(cfg.ClusterName, change.Nodes, cfg.HostgroupProliferation)
						if err != nil {
							consulLogger.Warn().Err(err).Msg("skipping server reconcile for current service change")
							continue
						}
						if _, err := serverReconciler.Reconcile(ctx, desired); err != nil {
							consulLogger.Error().Err(err).Msg("server reconcile failed")
						}
					}
					runUserSync("service-change")
				case <-userSyncCh:
					runUserSync("interval")
				case change := <-kvChanges:
					consulLogger.Info().
						Str("watch", "kv").
						Str("prefix", change.Prefix).
						Uint64("index", change.Index).
						Int("pair_count", len(change.Pairs)).
						Msg("received kv change event")

					if queryRulesReconciler != nil {
						desired, err := queryrulesreconcile.ParseKVPolicies(change.Prefix, cfg.ClusterName, change.Pairs)
						if err != nil {
							consulLogger.Error().Err(err).Msg("failed to parse query rule policies from consul kv payload")
							continue
						}
						summary, err := queryRulesReconciler.Reconcile(ctx, desired)
						if err != nil {
							consulLogger.Error().Err(err).Msg("query rule reconcile failed")
							continue
						}
						consulLogger.Info().
							Int("upserts", summary.Upserts).
							Int("deletes", summary.Deletes).
							Msg("query rule reconcile completed")
					}
				}
			}
		}()
	}

	httpLogger := logger.With().Str("component", "httpserver").Logger()
	server := httpserver.New(cfg.HTTPAddr, string(cfg.Mode), provider, httpLogger)

	err := server.Run(ctx)
	if provider.sqlClient != nil {
		if closeErr := provider.sqlClient.Close(); closeErr != nil {
			logger.Warn().Err(closeErr).Msg("sql close during shutdown failed")
		}
	}
	if userStateStore != nil {
		if closeErr := userStateStore.Close(); closeErr != nil {
			logger.Warn().Err(closeErr).Msg("user state store close during shutdown failed")
		}
	}
	if err != nil {
		return err
	}

	logger.Info().Msg("mode exited cleanly")
	return nil
}

func consulNodesToMySQLSource(nodes []consulwatch.ServiceNode) []mysqlsource.Node {
	out := make([]mysqlsource.Node, 0, len(nodes))
	seen := make(map[string]struct{}, len(nodes))
	for _, node := range nodes {
		if node.Port <= 0 || node.Address == "" {
			continue
		}
		mysqlNode := mysqlsource.Node{
			Name:    node.NodeName,
			Address: node.Address,
			Port:    node.Port,
		}
		key := mysqlNode.Key()
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, mysqlNode)
	}
	return out
}
