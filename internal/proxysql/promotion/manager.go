package promotion

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"

	"github.com/joshdurbin/proxysql-agent/internal/proxysql/repository"
	"github.com/rs/zerolog"
)

type TxRunner interface {
	InTx(ctx context.Context, operation string, fn func(context.Context, repository.Store) error) error
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

type CommandObserver interface {
	ObservePromotion(module, action string, success bool)
}

type ModulePolicy struct {
	Enabled       bool
	LoadToRuntime bool
	SaveToDisk    bool
}

type Config struct {
	SaveToDisk bool
	DryRun     bool
	Modules    map[Module]ModulePolicy
}

func DefaultConfig() Config {
	return Config{
		SaveToDisk: false,
		Modules: map[Module]ModulePolicy{
			ModuleMySQLServers: {
				Enabled:       true,
				LoadToRuntime: true,
				SaveToDisk:    false,
			},
			ModuleMySQLReplicationHostgroups: {
				Enabled:       true,
				LoadToRuntime: true,
				SaveToDisk:    false,
			},
			ModuleMySQLHostgroupAttributes: {
				Enabled:       true,
				LoadToRuntime: true,
				SaveToDisk:    false,
			},
			ModuleMySQLUsers: {
				Enabled:       true,
				LoadToRuntime: true,
				SaveToDisk:    false,
			},
			ModuleMySQLQueryRules: {
				Enabled:       true,
				LoadToRuntime: true,
				SaveToDisk:    false,
			},
		},
	}
}

func (c Config) Validate() error {
	for module, policy := range c.Modules {
		if !policy.Enabled && (policy.LoadToRuntime || policy.SaveToDisk) {
			return fmt.Errorf("module %s cannot set load/save when disabled", module)
		}
	}
	return nil
}

func (c Config) ModulePolicy(module Module) ModulePolicy {
	if c.Modules == nil {
		return ModulePolicy{Enabled: true, LoadToRuntime: true, SaveToDisk: false}
	}
	policy, ok := c.Modules[module]
	if !ok {
		return ModulePolicy{Enabled: true, LoadToRuntime: true, SaveToDisk: false}
	}
	return policy
}

type Operation struct {
	Module  Module
	Name    string
	Execute func(context.Context, repository.Store) error
}

type Plan struct {
	Operations []Operation
	Order      []Module
}

func NewPlan() Plan {
	return Plan{Operations: []Operation{}, Order: []Module{}}
}

func (p *Plan) Add(module Module, name string, fn func(context.Context, repository.Store) error) {
	p.Operations = append(p.Operations, Operation{Module: module, Name: name, Execute: fn})
}

type Manager struct {
	runner TxRunner
	cfg    Config
	logger zerolog.Logger
	obs    CommandObserver
	mu     sync.Mutex
}

func NewManager(runner TxRunner, cfg Config, logger zerolog.Logger, observers ...CommandObserver) (*Manager, error) {
	if runner == nil {
		return nil, errors.New("tx runner cannot be nil")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	var observer CommandObserver
	if len(observers) > 0 {
		observer = observers[0]
	}
	return &Manager{runner: runner, cfg: cfg, logger: logger, obs: observer}, nil
}

func (m *Manager) IsDryRun() bool {
	if m == nil {
		return false
	}
	return m.cfg.DryRun
}

func (m *Manager) Apply(ctx context.Context, plan Plan) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if len(plan.Operations) == 0 {
		m.logger.Debug().Msg("promotion apply called with no operations")
		return nil
	}

	opsByModule, firstSeenOrder, err := validateAndGroup(plan.Operations)
	if err != nil {
		return err
	}

	orderedModules := resolveOrder(plan.Order, firstSeenOrder)

	if m.cfg.DryRun {
		m.logger.Warn().
			Int("operation_count", len(plan.Operations)).
			Int("module_count", len(orderedModules)).
			Msg("promotion dry-run enabled; planned changes will not be written to ProxySQL")
		for _, module := range orderedModules {
			ops := opsByModule[module]
			if len(ops) == 0 {
				continue
			}

			policy := m.cfg.ModulePolicy(module)
			if !policy.Enabled {
				m.logger.Info().Str("module", string(module)).Msg("dry-run: skipping disabled promotion module")
				continue
			}

			opNames := make([]string, 0, len(ops))
			for _, op := range ops {
				opNames = append(opNames, op.Name)
			}
			m.logger.Info().
				Str("module", string(module)).
				Int("operation_count", len(ops)).
				Bool("load_to_runtime", policy.LoadToRuntime).
				Bool("save_to_disk", policy.SaveToDisk || m.cfg.SaveToDisk).
				Strs("operations", opNames).
				Msg("dry-run planned promotion module operations")
			m.observe(module, "dry_run", true)
		}
		return nil
	}

	for _, module := range orderedModules {
		ops := opsByModule[module]
		if len(ops) == 0 {
			continue
		}

		policy := m.cfg.ModulePolicy(module)
		if !policy.Enabled {
			m.logger.Info().Str("module", string(module)).Msg("skipping disabled promotion module")
			continue
		}

		if err := m.runner.InTx(ctx, fmt.Sprintf("apply-%s", module), func(txCtx context.Context, q repository.Store) error {
			for _, op := range ops {
				if err := op.Execute(txCtx, q); err != nil {
					return fmt.Errorf("operation %q failed: %w", op.Name, err)
				}
			}
			return nil
		}); err != nil {
			return fmt.Errorf("apply transaction for module %s: %w", module, err)
		}

		if policy.LoadToRuntime {
			if err := m.loadToRuntime(ctx, module); err != nil {
				return err
			}
		}
		if policy.SaveToDisk || m.cfg.SaveToDisk {
			if err := m.saveToDisk(ctx, module); err != nil {
				return err
			}
		}
	}

	return nil
}

func validateAndGroup(ops []Operation) (map[Module][]Operation, []Module, error) {
	opsByModule := make(map[Module][]Operation)
	order := make([]Module, 0, len(ops))
	seen := make(map[Module]bool)

	for idx, op := range ops {
		if op.Execute == nil {
			return nil, nil, fmt.Errorf("operation[%d] has nil Execute callback", idx)
		}
		if op.Name == "" {
			op.Name = fmt.Sprintf("op-%d", idx)
		}
		opsByModule[op.Module] = append(opsByModule[op.Module], op)
		if !seen[op.Module] {
			seen[op.Module] = true
			order = append(order, op.Module)
		}
	}

	return opsByModule, order, nil
}

func resolveOrder(explicit, fromOps []Module) []Module {
	ordered := make([]Module, 0, len(DefaultModuleOrder)+len(fromOps))
	seen := make(map[Module]struct{})

	appendIfNew := func(module Module) {
		if _, exists := seen[module]; exists {
			return
		}
		seen[module] = struct{}{}
		ordered = append(ordered, module)
	}

	if len(explicit) > 0 {
		for _, module := range explicit {
			appendIfNew(module)
		}
	} else {
		for _, module := range DefaultModuleOrder {
			appendIfNew(module)
		}
	}

	for _, module := range fromOps {
		appendIfNew(module)
	}

	return ordered
}

func (m *Manager) loadToRuntime(ctx context.Context, module Module) error {
	target, err := module.runtimeCommandTarget()
	if err != nil {
		return err
	}
	query := fmt.Sprintf("load %s to runtime", target)
	if _, err := m.runner.ExecContext(ctx, query); err != nil {
		m.observe(module, "load_to_runtime", false)
		return fmt.Errorf("load to runtime failed for module %s: %w", module, err)
	}
	m.observe(module, "load_to_runtime", true)
	m.logger.Info().Str("module", string(module)).Str("query", query).Msg("promotion load-to-runtime executed")
	return nil
}

func (m *Manager) saveToDisk(ctx context.Context, module Module) error {
	target, err := module.runtimeCommandTarget()
	if err != nil {
		return err
	}
	query := fmt.Sprintf("save %s to disk", target)
	if _, err := m.runner.ExecContext(ctx, query); err != nil {
		m.observe(module, "save_to_disk", false)
		return fmt.Errorf("save to disk failed for module %s: %w", module, err)
	}
	m.observe(module, "save_to_disk", true)
	m.logger.Info().Str("module", string(module)).Str("query", query).Msg("promotion save-to-disk executed")
	return nil
}

func (m *Manager) observe(module Module, action string, success bool) {
	if m.obs == nil {
		return
	}
	m.obs.ObservePromotion(string(module), action, success)
}
