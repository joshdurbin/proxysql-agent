package modes

import (
	"context"
	"sync"
	"time"

	"github.com/joshdurbin/proxysql-agent/internal/config"
	consulwatch "github.com/joshdurbin/proxysql-agent/internal/consul"
	"github.com/joshdurbin/proxysql-agent/internal/httpserver"
	agentmetrics "github.com/joshdurbin/proxysql-agent/internal/metrics"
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
	staleness      time.Duration
	queryProbeDefs []config.QueryProbeConfig
	metrics        *agentmetrics.Collector

	mu                   sync.RWMutex
	lastReconcileSuccess time.Time
	queryProbeResults    map[string]queryProbeResult
}

type queryProbeResult struct {
	Target   string
	LastRun  time.Time
	Duration time.Duration
	Success  bool
	Error    string
}

func (p *probeProvider) RecordReconcileSuccess(at time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.lastReconcileSuccess = at.UTC()
}

func (p *probeProvider) RecordQueryProbe(name, target string, success bool, duration time.Duration, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	result := queryProbeResult{
		Target:   target,
		LastRun:  time.Now().UTC(),
		Duration: duration,
		Success:  success,
	}
	if err != nil {
		result.Error = err.Error()
	}
	p.queryProbeResults[name] = result
}

func (p *probeProvider) ProbeState() httpserver.ProbeState {
	healthy := true
	ready := true

	p.mu.RLock()
	lastReconcile := p.lastReconcileSuccess
	queryProbeResults := make(map[string]queryProbeResult, len(p.queryProbeResults))
	for name, result := range p.queryProbeResults {
		queryProbeResults[name] = result
	}
	p.mu.RUnlock()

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

	now := time.Now().UTC()
	if p.staleness > 0 && p.mode == config.ModeAgent {
		if lastReconcile.IsZero() {
			healthy = false
			ready = false
			details["config_staleness_seconds"] = -1
			details["config_stale"] = true
		} else {
			age := now.Sub(lastReconcile)
			details["config_staleness_seconds"] = age.Seconds()
			details["config_stale"] = age > p.staleness
			if p.metrics != nil {
				p.metrics.SetConfigStaleness(age)
			}
			if age > p.staleness {
				healthy = false
				ready = false
			}
		}
	}

	if len(p.queryProbeDefs) > 0 {
		probesHealthy := true
		probeDetails := make(map[string]any, len(p.queryProbeDefs))
		for _, def := range p.queryProbeDefs {
			result, ok := queryProbeResults[def.Name]
			if !ok {
				probesHealthy = false
				probeDetails[def.Name] = map[string]any{
					"target":  def.Target,
					"success": false,
					"error":   "probe not run yet",
				}
				continue
			}
			if !result.Success {
				probesHealthy = false
			}
			probeDetails[def.Name] = map[string]any{
				"target":   result.Target,
				"success":  result.Success,
				"duration": result.Duration.String(),
				"last_run": result.LastRun,
				"error":    result.Error,
			}
		}
		details["query_probes"] = probeDetails
		if !probesHealthy {
			healthy = false
			ready = false
		}
	}

	return httpserver.ProbeState{Healthy: healthy, Ready: ready, Details: details}
}

func run(ctx context.Context, cfg config.Config, logger zerolog.Logger) error {
	metrics := agentmetrics.Global()

	provider := &probeProvider{
		mode:              cfg.Mode,
		started:           time.Now().UTC(),
		requireSQL:        cfg.ReadinessRequireSQL,
		sqlConfigured:     cfg.SQL.Enabled,
		consulEnabled:     cfg.Mode == config.ModeAgent && cfg.Consul.Enabled,
		staleness:         cfg.Health.ConfigStalenessThreshold,
		queryProbeDefs:    append([]config.QueryProbeConfig(nil), cfg.Health.QueryProbes...),
		queryProbeResults: make(map[string]queryProbeResult),
		metrics:           metrics,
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
		manager, err := promotion.NewManager(txRunner, promotionCfg, promotionLogger, metrics)
		if err != nil {
			return err
		}
		promotionManager = manager
		provider.promotionReady = true
	}

	if cfg.SQL.Enabled && len(cfg.Health.QueryProbes) > 0 {
		probeInterval := 15 * time.Second
		if cfg.Health.ConfigStalenessThreshold > 0 {
			candidate := cfg.Health.ConfigStalenessThreshold / 2
			if candidate > 0 && candidate < probeInterval {
				probeInterval = candidate
			}
		}
		if probeInterval < time.Second {
			probeInterval = time.Second
		}

		runProbes := func() {
			for _, probe := range cfg.Health.QueryProbes {
				start := time.Now()
				probeCtx, cancel := context.WithTimeout(ctx, probe.Timeout)
				rows, err := provider.sqlClient.QueryContext(probeCtx, probe.Query)
				if rows != nil {
					_ = rows.Close()
				}
				cancel()

				success := err == nil
				duration := time.Since(start)
				provider.RecordQueryProbe(probe.Name, probe.Target, success, duration, err)
				metrics.SetQueryProbeStatus(probe.Name, probe.Target, success)
			}
		}

		go func() {
			ticker := time.NewTicker(probeInterval)
			defer ticker.Stop()
			runProbes()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					runProbes()
				}
			}
		}()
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
			reconciler, err := serversreconcile.NewReconciler(
				txRunner,
				promotionManager,
				serversreconcile.Config{
					DisappearanceTTL: cfg.ServerSync.DisappearanceTTL,
				},
				logger.With().Str("component", "server-reconciler").Logger(),
			)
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
			var serverReconcileTicker *time.Ticker
			var serverReconcileCh <-chan time.Time
			if serverReconciler != nil {
				interval := cfg.SyncIntervals.FullReconcile
				if interval <= 0 {
					interval = cfg.SyncIntervals.ServiceWatchFallback
				}
				if interval <= 0 {
					interval = 30 * time.Second
				}
				serverReconcileTicker = time.NewTicker(interval)
				serverReconcileCh = serverReconcileTicker.C
				defer serverReconcileTicker.Stop()
			}

			var userSyncTicker *time.Ticker
			var userSyncCh <-chan time.Time
			if userReconciler != nil {
				userSyncTicker = time.NewTicker(cfg.SyncIntervals.UserSync)
				userSyncCh = userSyncTicker.C
				defer userSyncTicker.Stop()
			}

			latestServiceNodes := make([]consulwatch.ServiceNode, 0)
			latestMySQLNodes := make([]mysqlsource.Node, 0)
			runServerReconcile := func(trigger string) {
				if serverReconciler == nil {
					return
				}
				started := time.Now()
				desired, err := serversreconcile.BuildDesiredState(cfg.ClusterName, latestServiceNodes, cfg.HostgroupProliferation)
				if err != nil {
					metrics.ObserveReconcile("servers", time.Since(started), false)
					consulLogger.Warn().Err(err).Str("trigger", trigger).Msg("skipping server reconcile")
					return
				}
				if _, err := serverReconciler.Reconcile(ctx, desired); err != nil {
					metrics.ObserveReconcile("servers", time.Since(started), false)
					consulLogger.Error().Err(err).Str("trigger", trigger).Msg("server reconcile failed")
					return
				}
				metrics.ObserveReconcile("servers", time.Since(started), true)
				provider.RecordReconcileSuccess(time.Now().UTC())
			}
			runUserSync := func(trigger string) {
				if userReconciler == nil {
					return
				}
				if len(latestMySQLNodes) == 0 {
					consulLogger.Warn().Str("trigger", trigger).Msg("skipping user sync: no mysql nodes discovered yet")
					return
				}

				started := time.Now()
				summary, err := userReconciler.Reconcile(ctx, latestMySQLNodes)
				if err != nil {
					metrics.ObserveReconcile("users", time.Since(started), false)
					consulLogger.Error().Err(err).Str("trigger", trigger).Msg("user reconcile failed")
					return
				}
				metrics.ObserveReconcile("users", time.Since(started), true)
				provider.RecordReconcileSuccess(time.Now().UTC())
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
					metrics.IncWatchEvent("service")
					latestServiceNodes = append([]consulwatch.ServiceNode(nil), change.Nodes...)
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

					runServerReconcile("service-change")
					runUserSync("service-change")
				case <-serverReconcileCh:
					runServerReconcile("interval")
				case <-userSyncCh:
					runUserSync("interval")
				case change := <-kvChanges:
					metrics.IncWatchEvent("kv")
					consulLogger.Info().
						Str("watch", "kv").
						Str("prefix", change.Prefix).
						Uint64("index", change.Index).
						Int("pair_count", len(change.Pairs)).
						Msg("received kv change event")

					if queryRulesReconciler != nil {
						started := time.Now()
						desired, err := queryrulesreconcile.ParseKVPolicies(change.Prefix, cfg.ClusterName, change.Pairs)
						if err != nil {
							metrics.ObserveReconcile("query_rules", time.Since(started), false)
							consulLogger.Error().Err(err).Msg("failed to parse query rule policies from consul kv payload")
							continue
						}
						summary, err := queryRulesReconciler.Reconcile(ctx, desired)
						if err != nil {
							metrics.ObserveReconcile("query_rules", time.Since(started), false)
							consulLogger.Error().Err(err).Msg("query rule reconcile failed")
							continue
						}
						metrics.ObserveReconcile("query_rules", time.Since(started), true)
						provider.RecordReconcileSuccess(time.Now().UTC())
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
