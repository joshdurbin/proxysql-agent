package modes

import (
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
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
	"github.com/joshdurbin/proxysql-agent/internal/state"
	"github.com/rs/zerolog"
)

type probeProvider struct {
	mode                         config.Mode
	started                      time.Time
	requireSQL                   bool
	sqlConfigured                bool
	promotionReady               bool
	consulEnabled                bool
	failOnLocalConsulMaintenance bool
	sqlClient                    sqlclient.Service
	staleness                    time.Duration
	queryProbeDefs               []config.QueryProbeConfig
	metrics                      *agentmetrics.Collector

	mu                     sync.RWMutex
	lastReconcileSuccess   time.Time
	queryProbeResults      map[string]queryProbeResult
	localConsulMaintenance bool
	localConsulLastChecked time.Time
	localConsulCheckError  string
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

func (p *probeProvider) RecordLocalConsulMaintenance(maintenance bool, checkedAt time.Time, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.localConsulMaintenance = maintenance
	p.localConsulLastChecked = checkedAt.UTC()
	if err != nil {
		p.localConsulCheckError = err.Error()
		return
	}
	p.localConsulCheckError = ""
}

func (p *probeProvider) ProbeState() httpserver.ProbeState {
	healthy := true
	ready := true
	configStale := false
	sqlConnected := false
	localConsulMaintenance := false
	localConsulLastChecked := time.Time{}
	localConsulCheckError := ""

	p.mu.RLock()
	lastReconcile := p.lastReconcileSuccess
	queryProbeResults := make(map[string]queryProbeResult, len(p.queryProbeResults))
	for name, result := range p.queryProbeResults {
		queryProbeResults[name] = result
	}
	localConsulMaintenance = p.localConsulMaintenance
	localConsulLastChecked = p.localConsulLastChecked
	localConsulCheckError = p.localConsulCheckError
	p.mu.RUnlock()

	details := map[string]any{
		"mode":            p.mode,
		"uptime":          time.Since(p.started).String(),
		"sql_used":        p.sqlConfigured,
		"promotion_ready": p.promotionReady,
		"consul_enabled":  p.consulEnabled,
	}

	if p.failOnLocalConsulMaintenance {
		details["local_consul_maintenance_enforced"] = true
		details["local_consul_maintenance"] = localConsulMaintenance
		if !localConsulLastChecked.IsZero() {
			details["local_consul_maintenance_last_checked"] = localConsulLastChecked
		}
		if localConsulCheckError != "" {
			details["local_consul_maintenance_error"] = localConsulCheckError
		}
		if localConsulMaintenance {
			healthy = false
			ready = false
		}
	}

	if !p.sqlConfigured {
		details["proxysql_sql_connected"] = false
		details["readiness_require_sql"] = p.requireSQL
		if p.requireSQL {
			healthy = false
			ready = false
		}
		if p.metrics != nil {
			p.metrics.SetHealthStatus(healthy, ready, sqlConnected, configStale, localConsulMaintenance)
		}
		return httpserver.ProbeState{Healthy: healthy, Ready: ready, Details: details}
	}

	connected := p.sqlClient != nil && p.sqlClient.Connected()
	sqlConnected = connected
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
			configStale = true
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
				configStale = true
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

	if p.metrics != nil {
		p.metrics.SetHealthStatus(healthy, ready, sqlConnected, configStale, localConsulMaintenance)
	}
	return httpserver.ProbeState{Healthy: healthy, Ready: ready, Details: details}
}

func run(ctx context.Context, cfg config.Config, logger zerolog.Logger) error {
	metrics := agentmetrics.Global()

	provider := &probeProvider{
		mode:                         cfg.Mode,
		started:                      time.Now().UTC(),
		requireSQL:                   cfg.ReadinessRequireSQL,
		sqlConfigured:                cfg.SQL.Enabled,
		consulEnabled:                cfg.Mode == config.ModeAgent && cfg.Consul.Enabled,
		failOnLocalConsulMaintenance: cfg.Health.FailOnLocalConsulMaintenance,
		staleness:                    cfg.Health.ConfigStalenessThreshold,
		queryProbeDefs:               append([]config.QueryProbeConfig(nil), cfg.Health.QueryProbes...),
		queryProbeResults:            make(map[string]queryProbeResult),
		metrics:                      metrics,
	}
	if cfg.DryRun {
		logger.Warn().Msg("dry_run=true: ProxySQL apply operations will be planned and logged but not written")
	}
	metrics.SetUptime(string(cfg.Mode), time.Since(provider.started))
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				metrics.SetUptime(string(cfg.Mode), time.Since(provider.started))
				_ = provider.ProbeState()
			}
		}
	}()

	var promotionManager *promotion.Manager
	var txRunner *repository.SQLCTxRunner
	var userStateStore *state.UserRetentionStore

	if cfg.SQL.Enabled {
		sqlDeps, err := buildSQLDependencies(cfg, logger, metrics)
		if err != nil {
			return err
		}
		provider.sqlClient = sqlDeps.Client
		provider.sqlClient.Start(ctx)
		txRunner = sqlDeps.TxRunner
		promotionManager = sqlDeps.PromotionManager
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
				metrics.ObserveQueryProbe(probe.Name, probe.Target, duration, success)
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

	var consulClient *consulwatch.Client
	consulLogger := logger.With().Str("component", "consul").Logger()
	if cfg.Consul.Enabled && (cfg.Mode == config.ModeAgent || cfg.Health.FailOnLocalConsulMaintenance) {
		var err error
		consulClient, err = consulwatch.NewClient(consulwatch.Config{
			Address:      cfg.Consul.Address,
			Token:        cfg.Consul.Token,
			Datacenter:   cfg.Consul.Datacenter,
			WaitTime:     cfg.Consul.WaitTime,
			ErrorBackoff: cfg.Consul.ErrorBackoff,
		}, consulLogger)
		if err != nil {
			return err
		}
	}

	if cfg.Consul.Enabled && cfg.Health.FailOnLocalConsulMaintenance {
		if consulClient == nil {
			return fmt.Errorf("consul client is required when health.fail_on_local_consul_maintenance=true")
		}

		checkLocalConsulMaintenance := func() {
			maintenance, err := consulClient.IsLocalNodeInMaintenance()
			provider.RecordLocalConsulMaintenance(maintenance, time.Now().UTC(), err)
			if err != nil {
				consulLogger.Warn().Err(err).Msg("failed to determine local consul maintenance state")
			}
		}
		checkLocalConsulMaintenance()
		go func() {
			ticker := time.NewTicker(5 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					checkLocalConsulMaintenance()
				}
			}
		}()
	}

	if cfg.Mode == config.ModeAgent && cfg.Consul.Enabled {
		sourceDSNTemplate, mysqlSourceConfigured, err := mysqlsource.BuildDSNTemplate(mysqlsource.ConnectionConfig{
			DSNTemplate: cfg.MySQLSource.DSNTemplate,
			Username:    cfg.MySQLSource.Username,
			Password:    cfg.MySQLSource.Password,
			Database:    cfg.MySQLSource.Database,
		})
		if err != nil {
			return err
		}

		if consulClient == nil {
			return fmt.Errorf("consul client is not initialized")
		}

		agentServiceRegistration, err := buildAgentServiceRegistration(cfg)
		if err != nil {
			return err
		}
		if err := consulClient.RegisterAgentService(agentServiceRegistration); err != nil {
			return err
		}
		defer func() {
			if err := consulClient.DeregisterService(agentServiceRegistration.ServiceID); err != nil {
				consulLogger.Warn().Err(err).Str("service_id", agentServiceRegistration.ServiceID).Msg("failed to deregister proxysql-agent consul service")
			}
		}()

		var topologyProbe *mysqlsource.TopologyProbe
		if mysqlSourceConfigured {
			topologyChecker, err := mysqlsource.NewSQLSuperReadOnlyChecker(mysqlsource.SQLSuperReadOnlyCheckerConfig{
				DSNTemplate:      sourceDSNTemplate,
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
		if txRunner != nil && promotionManager != nil && mysqlSourceConfigured {
			policy, err := usersreconcile.BuildPolicy(cfg)
			if err != nil {
				return err
			}
			store, err := state.NewUserRetentionStore(cfg.UserSync.StateDBPath)
			if err != nil {
				return err
			}
			userStateStore = store

			source, err := usersreconcile.NewMySQLSource(
				sourceDSNTemplate,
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
		peerServiceChanges := make(chan consulwatch.AgentServiceChange, 4)
		kvChanges := make(chan consulwatch.KVChange, 4)

		go watcher.WatchService(ctx, cfg.UpstreamService, consulwatch.WatchConfig{}, serviceChanges)
		go watcher.WatchAgentService(ctx, cfg.Consul.AgentPeerService, consulwatch.WatchConfig{}, peerServiceChanges)
		go watcher.WatchKVPrefix(ctx, cfg.QueryCachePrefix, consulwatch.WatchConfig{}, kvChanges)

		go func() {
			var fullReconcileTicker *time.Ticker
			var fullReconcileCh <-chan time.Time
			if serverReconciler != nil || userReconciler != nil || queryRulesReconciler != nil {
				interval := cfg.SyncIntervals.FullReconcile
				if interval <= 0 {
					interval = cfg.SyncIntervals.ServiceWatchFallback
				}
				if interval <= 0 {
					interval = 30 * time.Second
				}
				fullReconcileTicker = time.NewTicker(interval)
				fullReconcileCh = fullReconcileTicker.C
				defer fullReconcileTicker.Stop()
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
			latestPeerNodes := make([]consulwatch.AgentServiceNode, 0)
			latestKVPairs := make([]consulwatch.KVPair, 0)
			activePeerCount := 1
			serviceBootstrapped := false
			kvBootstrapped := false
			runServerReconcile := func(trigger string) {
				if serverReconciler == nil {
					return
				}
				if !serviceBootstrapped {
					consulLogger.Debug().Str("trigger", trigger).Msg("skipping server reconcile: service snapshot not initialized")
					return
				}
				started := time.Now()
				desired, err := serversreconcile.BuildDesiredStateWithPeerCount(cfg.ClusterName, latestServiceNodes, cfg.HostgroupProliferation, activePeerCount)
				if err != nil {
					metrics.ObserveReconcile("servers", time.Since(started), false)
					consulLogger.Warn().Err(err).Str("trigger", trigger).Msg("skipping server reconcile")
					return
				}
				metrics.SetKnownCount("consul_service_nodes", len(latestServiceNodes))
				metrics.SetKnownCount("db_nodes", len(latestMySQLNodes))
				metrics.SetKnownCount("proxysql_servers_desired", len(desired.Servers))
				metrics.SetKnownCount("replication_hostgroups_desired", len(desired.ReplicationHostgroups))
				metrics.SetKnownCount("hostgroup_attributes_desired", len(desired.HostgroupAttributes))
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
				if !serviceBootstrapped {
					consulLogger.Debug().Str("trigger", trigger).Msg("skipping user reconcile: service snapshot not initialized")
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
				metrics.SetKnownCount("users_source", summary.SourceUsers)
				consulLogger.Info().
					Str("trigger", trigger).
					Str("source_node", summary.SourceNode).
					Int("source_users", summary.SourceUsers).
					Int("upserts", summary.Upserts).
					Int("deletes", summary.Deletes).
					Msg("user reconcile completed")
			}
			runQueryRuleReconcile := func(trigger string) {
				if queryRulesReconciler == nil {
					return
				}
				if !kvBootstrapped {
					consulLogger.Debug().Str("trigger", trigger).Msg("skipping query rule reconcile: kv snapshot not initialized")
					return
				}

				started := time.Now()
				desired, err := queryrulesreconcile.ParseKVPolicies(cfg.QueryCachePrefix, cfg.ClusterName, latestKVPairs)
				if err != nil {
					metrics.ObserveReconcile("query_rules", time.Since(started), false)
					consulLogger.Error().Err(err).Str("trigger", trigger).Msg("failed to parse query rule policies from consul kv payload")
					return
				}
				metrics.SetKnownCount("kv_pairs", len(latestKVPairs))
				metrics.SetKnownCount("query_rules_desired", len(desired.Rules))
				summary, err := queryRulesReconciler.Reconcile(ctx, desired)
				if err != nil {
					metrics.ObserveReconcile("query_rules", time.Since(started), false)
					consulLogger.Error().Err(err).Str("trigger", trigger).Msg("query rule reconcile failed")
					return
				}
				metrics.ObserveReconcile("query_rules", time.Since(started), true)
				provider.RecordReconcileSuccess(time.Now().UTC())
				consulLogger.Info().
					Str("trigger", trigger).
					Int("upserts", summary.Upserts).
					Int("deletes", summary.Deletes).
					Msg("query rule reconcile completed")
			}
			runFullReconcile := func(trigger string) {
				runServerReconcile(trigger + ":servers")
				runUserSync(trigger + ":users")
				runQueryRuleReconcile(trigger + ":query-rules")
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
					metrics.SetKnownCount("consul_service_nodes", len(latestServiceNodes))
					metrics.SetKnownCount("db_nodes", len(latestMySQLNodes))
					serviceBootstrapped = true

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
				case change := <-peerServiceChanges:
					metrics.IncWatchEvent("peer_service")
					latestPeerNodes = append([]consulwatch.AgentServiceNode(nil), change.Nodes...)
					activePeerCount = countActivePeers(cfg.ClusterName, latestPeerNodes)
					metrics.SetKnownCount("peers_total", len(change.Nodes))
					metrics.SetKnownCount("peers_active", activePeerCount)
					consulLogger.Info().
						Str("watch", "peer_service").
						Str("service", change.Service).
						Uint64("index", change.Index).
						Int("peer_count", len(change.Nodes)).
						Int("active_peer_count", activePeerCount).
						Int("metadata_issue_count", len(change.MetadataIssues)).
						Msg("received proxysql-agent peer service change event")
					if len(change.MetadataIssues) > 0 {
						consulLogger.Warn().Strs("issues", change.MetadataIssues).Msg("peer service metadata validation issues")
					}
					runServerReconcile("peer-service-change")
				case <-fullReconcileCh:
					runFullReconcile("full-interval")
				case <-userSyncCh:
					runUserSync("user-interval")
				case change := <-kvChanges:
					metrics.IncWatchEvent("kv")
					latestKVPairs = append([]consulwatch.KVPair(nil), change.Pairs...)
					metrics.SetKnownCount("kv_pairs", len(latestKVPairs))
					kvBootstrapped = true
					consulLogger.Info().
						Str("watch", "kv").
						Str("prefix", change.Prefix).
						Uint64("index", change.Index).
						Int("pair_count", len(change.Pairs)).
						Msg("received kv change event")
					runQueryRuleReconcile("kv-change")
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

func countActivePeers(clusterName string, nodes []consulwatch.AgentServiceNode) int {
	clusterName = strings.TrimSpace(clusterName)
	active := 0
	for _, node := range nodes {
		if node.Port <= 0 || strings.TrimSpace(node.Address) == "" {
			continue
		}
		if clusterName != "" && strings.TrimSpace(node.Metadata.Cluster) != "" && strings.TrimSpace(node.Metadata.Cluster) != clusterName {
			continue
		}
		if node.Metadata.MaintenanceMode {
			continue
		}
		active++
	}
	if active <= 0 {
		return 1
	}
	return active
}

func buildAgentServiceRegistration(cfg config.Config) (consulwatch.AgentServiceRegistration, error) {
	serviceName := strings.TrimSpace(cfg.Consul.AgentServiceName)
	if serviceName == "" {
		return consulwatch.AgentServiceRegistration{}, fmt.Errorf("consul.agent_service_name cannot be empty")
	}

	address := strings.TrimSpace(cfg.Consul.AgentServiceAddress)
	port := cfg.Consul.AgentServicePort

	httpHost, httpPort, err := splitHostPort(cfg.HTTPAddr)
	if err != nil {
		return consulwatch.AgentServiceRegistration{}, fmt.Errorf("derive consul service registration from http_addr %q: %w", cfg.HTTPAddr, err)
	}
	if port <= 0 {
		port = httpPort
	}
	if port <= 0 {
		return consulwatch.AgentServiceRegistration{}, fmt.Errorf("unable to determine consul agent service port from consul.agent_service_port or http_addr")
	}

	if address == "" {
		if isBindableWildcard(httpHost) || httpHost == "" {
			hostname, err := os.Hostname()
			if err != nil {
				return consulwatch.AgentServiceRegistration{}, fmt.Errorf("resolve hostname for consul agent service address: %w", err)
			}
			address = hostname
		} else {
			address = httpHost
		}
	}

	serviceID := strings.TrimSpace(cfg.Consul.AgentServiceID)
	if serviceID == "" {
		hostname, err := os.Hostname()
		if err != nil {
			hostname = "unknown-host"
		}
		hostname = strings.ReplaceAll(strings.TrimSpace(hostname), " ", "-")
		serviceID = fmt.Sprintf("%s-%s-%d", serviceName, hostname, port)
	}

	return consulwatch.AgentServiceRegistration{
		ServiceID:       serviceID,
		ServiceName:     serviceName,
		Address:         address,
		Port:            port,
		ClusterName:     strings.TrimSpace(cfg.ClusterName),
		UpstreamService: strings.TrimSpace(cfg.UpstreamService),
		PrometheusPath:  normalizeHTTPPath(cfg.Consul.AgentPrometheusPath),
		HealthPath:      normalizeHTTPPath(cfg.Consul.AgentServiceCheckPath),
		CheckInterval:   cfg.Consul.AgentCheckInterval,
		CheckTimeout:    cfg.Consul.AgentCheckTimeout,
		DeregisterAfter: cfg.Consul.AgentDeregisterAfter,
	}, nil
}

func splitHostPort(addr string) (string, int, error) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return "", 0, fmt.Errorf("empty address")
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		// Best effort for raw port strings such as "8080".
		if rawPort, convErr := strconv.Atoi(addr); convErr == nil {
			return "", rawPort, nil
		}
		return "", 0, err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return "", 0, err
	}
	return strings.TrimSpace(host), port, nil
}

func isBindableWildcard(host string) bool {
	switch strings.TrimSpace(strings.ToLower(host)) {
	case "", "0.0.0.0", "::", "[::]":
		return true
	default:
		return false
	}
}

func normalizeHTTPPath(path string) string {
	path = strings.TrimSpace(path)
	if path == "" {
		return "/"
	}
	if strings.HasPrefix(path, "/") {
		return path
	}
	return "/" + path
}
