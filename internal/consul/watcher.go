package consul

import (
	"context"
	"fmt"
	"strings"
	"time"

	consulapi "github.com/hashicorp/consul/api"
	"github.com/rs/zerolog"
)

type ServiceNode struct {
	ServiceID   string
	ServiceName string
	NodeName    string
	Address     string
	Port        int
	Tags        []string

	Metadata DBServiceMetadata
}

type ServiceChange struct {
	Service        string
	Index          uint64
	Nodes          []ServiceNode
	MetadataIssues []string
	ObservedAt     time.Time
}

type AgentServiceMetadata struct {
	Cluster         string
	UpstreamService string
	MaintenanceMode bool
}

type AgentServiceNode struct {
	ServiceID   string
	ServiceName string
	NodeName    string
	Address     string
	Port        int
	Tags        []string

	Metadata AgentServiceMetadata
}

type AgentServiceChange struct {
	Service        string
	Index          uint64
	Nodes          []AgentServiceNode
	MetadataIssues []string
	ObservedAt     time.Time
}

type KVPair struct {
	Key         string
	Value       []byte
	Flags       uint64
	ModifyIndex uint64
}

type KVChange struct {
	Prefix     string
	Index      uint64
	Pairs      []KVPair
	ObservedAt time.Time
}

type WatchConfig struct {
	WaitTime     time.Duration
	ErrorBackoff time.Duration
	InitialIndex uint64
}

type Watcher struct {
	backend             serviceKVAPI
	defaultWaitTime     time.Duration
	defaultErrorBackoff time.Duration
	logger              zerolog.Logger
}

func NewWatcher(backend serviceKVAPI, waitTime, errorBackoff time.Duration, logger zerolog.Logger) *Watcher {
	wait := waitTime
	backoff := errorBackoff
	if wait <= 0 {
		wait = defaultWaitTime
	}
	if backoff <= 0 {
		backoff = defaultErrorBackoff
	}

	return &Watcher{
		backend:             backend,
		defaultWaitTime:     wait,
		defaultErrorBackoff: backoff,
		logger:              logger,
	}
}

func (w *Watcher) WatchService(ctx context.Context, service string, cfg WatchConfig, out chan<- ServiceChange) {
	service = strings.TrimSpace(service)
	if service == "" {
		w.logger.Error().Msg("watch service called with empty service name")
		return
	}

	waitTime, errorBackoff := w.normalizeWatchConfig(cfg)
	waitIndex := cfg.InitialIndex
	lastEmittedIndex := uint64(0)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		entries, meta, err := w.backend.HealthService(service, &consulapi.QueryOptions{
			WaitIndex: waitIndex,
			WaitTime:  waitTime,
		})
		if err != nil {
			w.logger.Warn().
				Err(err).
				Str("service", service).
				Uint64("wait_index", waitIndex).
				Msg("consul service watch query failed")
			if !sleepWithContext(ctx, errorBackoff) {
				return
			}
			continue
		}
		if meta == nil {
			w.logger.Warn().Str("service", service).Msg("consul service watch returned nil query metadata")
			if !sleepWithContext(ctx, errorBackoff) {
				return
			}
			continue
		}

		if meta.LastIndex > 0 && meta.LastIndex < waitIndex {
			w.logger.Info().
				Str("service", service).
				Uint64("wait_index", waitIndex).
				Uint64("last_index", meta.LastIndex).
				Msg("consul service watch index reset detected; restarting from index 0")
			waitIndex = 0
			lastEmittedIndex = 0
			continue
		}

		waitIndex = meta.LastIndex
		if meta.LastIndex == 0 || meta.LastIndex == lastEmittedIndex {
			continue
		}

		nodes := make([]ServiceNode, 0, len(entries))
		issues := make([]string, 0)
		for _, entry := range entries {
			node, parseErr := serviceNodeFromEntry(entry)
			if parseErr != nil {
				issues = append(issues, parseErr.Error())
				continue
			}
			nodes = append(nodes, node)
		}

		change := ServiceChange{
			Service:        service,
			Index:          meta.LastIndex,
			Nodes:          nodes,
			MetadataIssues: issues,
			ObservedAt:     time.Now().UTC(),
		}
		if !sendServiceChange(ctx, out, change) {
			return
		}
		lastEmittedIndex = meta.LastIndex
	}
}

func (w *Watcher) WatchAgentService(ctx context.Context, service string, cfg WatchConfig, out chan<- AgentServiceChange) {
	service = strings.TrimSpace(service)
	if service == "" {
		w.logger.Error().Msg("watch agent service called with empty service name")
		return
	}

	waitTime, errorBackoff := w.normalizeWatchConfig(cfg)
	waitIndex := cfg.InitialIndex
	lastEmittedIndex := uint64(0)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		entries, meta, err := w.backend.HealthService(service, &consulapi.QueryOptions{
			WaitIndex: waitIndex,
			WaitTime:  waitTime,
		})
		if err != nil {
			w.logger.Warn().
				Err(err).
				Str("service", service).
				Uint64("wait_index", waitIndex).
				Msg("consul agent service watch query failed")
			if !sleepWithContext(ctx, errorBackoff) {
				return
			}
			continue
		}
		if meta == nil {
			w.logger.Warn().Str("service", service).Msg("consul agent service watch returned nil query metadata")
			if !sleepWithContext(ctx, errorBackoff) {
				return
			}
			continue
		}

		if meta.LastIndex > 0 && meta.LastIndex < waitIndex {
			w.logger.Info().
				Str("service", service).
				Uint64("wait_index", waitIndex).
				Uint64("last_index", meta.LastIndex).
				Msg("consul agent service watch index reset detected; restarting from index 0")
			waitIndex = 0
			lastEmittedIndex = 0
			continue
		}

		waitIndex = meta.LastIndex
		if meta.LastIndex == 0 || meta.LastIndex == lastEmittedIndex {
			continue
		}

		nodes := make([]AgentServiceNode, 0, len(entries))
		issues := make([]string, 0)
		for _, entry := range entries {
			node, parseErr := agentServiceNodeFromEntry(entry)
			if parseErr != nil {
				issues = append(issues, parseErr.Error())
				continue
			}
			nodes = append(nodes, node)
		}

		change := AgentServiceChange{
			Service:        service,
			Index:          meta.LastIndex,
			Nodes:          nodes,
			MetadataIssues: issues,
			ObservedAt:     time.Now().UTC(),
		}
		if !sendAgentServiceChange(ctx, out, change) {
			return
		}
		lastEmittedIndex = meta.LastIndex
	}
}

func (w *Watcher) WatchKVPrefix(ctx context.Context, prefix string, cfg WatchConfig, out chan<- KVChange) {
	prefix = strings.TrimSpace(prefix)
	if prefix == "" {
		w.logger.Error().Msg("watch kv called with empty prefix")
		return
	}

	waitTime, errorBackoff := w.normalizeWatchConfig(cfg)
	waitIndex := cfg.InitialIndex
	lastEmittedIndex := uint64(0)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		pairs, meta, err := w.backend.KVList(prefix, &consulapi.QueryOptions{
			WaitIndex: waitIndex,
			WaitTime:  waitTime,
		})
		if err != nil {
			w.logger.Warn().
				Err(err).
				Str("prefix", prefix).
				Uint64("wait_index", waitIndex).
				Msg("consul kv watch query failed")
			if !sleepWithContext(ctx, errorBackoff) {
				return
			}
			continue
		}
		if meta == nil {
			w.logger.Warn().Str("prefix", prefix).Msg("consul kv watch returned nil query metadata")
			if !sleepWithContext(ctx, errorBackoff) {
				return
			}
			continue
		}

		if meta.LastIndex > 0 && meta.LastIndex < waitIndex {
			w.logger.Info().
				Str("prefix", prefix).
				Uint64("wait_index", waitIndex).
				Uint64("last_index", meta.LastIndex).
				Msg("consul kv watch index reset detected; restarting from index 0")
			waitIndex = 0
			lastEmittedIndex = 0
			continue
		}

		waitIndex = meta.LastIndex
		if meta.LastIndex == 0 || meta.LastIndex == lastEmittedIndex {
			continue
		}

		change := KVChange{
			Prefix:     prefix,
			Index:      meta.LastIndex,
			Pairs:      convertKVPairs(pairs),
			ObservedAt: time.Now().UTC(),
		}
		if !sendKVChange(ctx, out, change) {
			return
		}
		lastEmittedIndex = meta.LastIndex
	}
}

func (w *Watcher) normalizeWatchConfig(cfg WatchConfig) (time.Duration, time.Duration) {
	waitTime := cfg.WaitTime
	if waitTime <= 0 {
		waitTime = w.defaultWaitTime
	}
	errorBackoff := cfg.ErrorBackoff
	if errorBackoff <= 0 {
		errorBackoff = w.defaultErrorBackoff
	}
	return waitTime, errorBackoff
}

func serviceNodeFromEntry(entry *consulapi.ServiceEntry) (ServiceNode, error) {
	if entry == nil {
		return ServiceNode{}, fmt.Errorf("nil service entry")
	}
	if entry.Node == nil {
		return ServiceNode{}, fmt.Errorf("service entry missing node")
	}
	if entry.Service == nil {
		return ServiceNode{}, fmt.Errorf("service entry missing service")
	}

	address, err := serviceAddressFromEntry(entry)
	if err != nil {
		return ServiceNode{}, err
	}

	meta, err := ParseDBServiceMetadata(entry.Service.Meta, entry.Node.Meta)
	if err != nil {
		return ServiceNode{}, fmt.Errorf("service %q/%q metadata invalid: %w", entry.Service.Service, entry.Service.ID, err)
	}
	maintenance, failing := classifyServiceEntryChecks(entry.Checks)
	meta.MaintenanceMode = meta.MaintenanceMode || maintenance
	if failing && !meta.MaintenanceMode {
		return ServiceNode{}, fmt.Errorf("service %q/%q has non-passing health checks", entry.Service.Service, entry.Service.ID)
	}

	return ServiceNode{
		ServiceID:   entry.Service.ID,
		ServiceName: entry.Service.Service,
		NodeName:    entry.Node.Node,
		Address:     address,
		Port:        entry.Service.Port,
		Tags:        append([]string(nil), entry.Service.Tags...),
		Metadata:    meta,
	}, nil
}

func agentServiceNodeFromEntry(entry *consulapi.ServiceEntry) (AgentServiceNode, error) {
	if entry == nil {
		return AgentServiceNode{}, fmt.Errorf("nil service entry")
	}
	if entry.Node == nil {
		return AgentServiceNode{}, fmt.Errorf("service entry missing node")
	}
	if entry.Service == nil {
		return AgentServiceNode{}, fmt.Errorf("service entry missing service")
	}

	address, err := serviceAddressFromEntry(entry)
	if err != nil {
		return AgentServiceNode{}, err
	}

	meta, err := parseAgentServiceMetadata(entry.Service.Meta, entry.Node.Meta)
	if err != nil {
		return AgentServiceNode{}, fmt.Errorf("service %q/%q metadata invalid: %w", entry.Service.Service, entry.Service.ID, err)
	}
	maintenance, failing := classifyServiceEntryChecks(entry.Checks)
	meta.MaintenanceMode = meta.MaintenanceMode || maintenance
	if failing && !meta.MaintenanceMode {
		return AgentServiceNode{}, fmt.Errorf("service %q/%q has non-passing health checks", entry.Service.Service, entry.Service.ID)
	}

	return AgentServiceNode{
		ServiceID:   entry.Service.ID,
		ServiceName: entry.Service.Service,
		NodeName:    entry.Node.Node,
		Address:     address,
		Port:        entry.Service.Port,
		Tags:        append([]string(nil), entry.Service.Tags...),
		Metadata:    meta,
	}, nil
}

func parseAgentServiceMetadata(serviceMeta, nodeMeta map[string]string) (AgentServiceMetadata, error) {
	lookup := func(key string) string {
		if value, ok := serviceMeta[key]; ok {
			return strings.TrimSpace(value)
		}
		if value, ok := nodeMeta[key]; ok {
			return strings.TrimSpace(value)
		}
		return ""
	}

	cluster := lookup("cluster")
	if cluster == "" {
		return AgentServiceMetadata{}, fmt.Errorf("missing metadata key: cluster")
	}

	meta := AgentServiceMetadata{
		Cluster:         cluster,
		UpstreamService: lookup("upstream_service"),
	}
	if raw := lookup("maintenance_mode"); raw != "" {
		parsed, err := parseBool(raw, "maintenance_mode")
		if err != nil {
			return AgentServiceMetadata{}, err
		}
		meta.MaintenanceMode = parsed
	}
	return meta, nil
}

func serviceAddressFromEntry(entry *consulapi.ServiceEntry) (string, error) {
	address := strings.TrimSpace(entry.Service.Address)
	if address == "" {
		address = strings.TrimSpace(entry.Node.Address)
	}
	if address == "" {
		return "", fmt.Errorf("service %q/%q has empty address", entry.Service.Service, entry.Service.ID)
	}
	return address, nil
}

func classifyServiceEntryChecks(checks consulapi.HealthChecks) (maintenance bool, failing bool) {
	for _, check := range checks {
		if check == nil {
			continue
		}

		checkID := strings.ToLower(strings.TrimSpace(check.CheckID))
		checkName := strings.ToLower(strings.TrimSpace(check.Name))
		if strings.Contains(checkID, "maintenance") || strings.Contains(checkName, "maintenance") {
			maintenance = true
			continue
		}

		status := strings.ToLower(strings.TrimSpace(check.Status))
		if status != "" && status != consulapi.HealthPassing {
			failing = true
		}
	}
	return maintenance, failing
}

func convertKVPairs(pairs consulapi.KVPairs) []KVPair {
	out := make([]KVPair, 0, len(pairs))
	for _, pair := range pairs {
		if pair == nil {
			continue
		}
		valueCopy := append([]byte(nil), pair.Value...)
		out = append(out, KVPair{
			Key:         pair.Key,
			Value:       valueCopy,
			Flags:       pair.Flags,
			ModifyIndex: pair.ModifyIndex,
		})
	}
	return out
}

func sendServiceChange(ctx context.Context, out chan<- ServiceChange, change ServiceChange) bool {
	select {
	case <-ctx.Done():
		return false
	case out <- change:
		return true
	}
}

func sendKVChange(ctx context.Context, out chan<- KVChange, change KVChange) bool {
	select {
	case <-ctx.Done():
		return false
	case out <- change:
		return true
	}
}

func sendAgentServiceChange(ctx context.Context, out chan<- AgentServiceChange, change AgentServiceChange) bool {
	select {
	case <-ctx.Done():
		return false
	case out <- change:
		return true
	}
}

func sleepWithContext(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
