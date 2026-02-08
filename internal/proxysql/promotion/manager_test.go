package promotion

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/joshdurbin/proxysql-agent/internal/proxysql/repository"
	"github.com/rs/zerolog"
)

type fakeResult int64

func (f fakeResult) LastInsertId() (int64, error) { return 0, nil }
func (f fakeResult) RowsAffected() (int64, error) { return int64(f), nil }

type fakeRunner struct {
	txCalls   []string
	execCalls []string
	txErr     error
	execErr   error
}

func (f *fakeRunner) InTx(ctx context.Context, operation string, fn func(context.Context, repository.Store) error) error {
	f.txCalls = append(f.txCalls, operation)
	if f.txErr != nil {
		return f.txErr
	}
	return fn(ctx, &fakeStore{})
}

func (f *fakeRunner) ExecContext(_ context.Context, query string, _ ...any) (sql.Result, error) {
	f.execCalls = append(f.execCalls, query)
	if f.execErr != nil {
		return nil, f.execErr
	}
	return fakeResult(1), nil
}

type fakeStore struct {
	repository.Store
}

type fakeObserver struct {
	calls []struct {
		module  string
		action  string
		success bool
	}
}

func (f *fakeObserver) ObservePromotion(module, action string, success bool) {
	f.calls = append(f.calls, struct {
		module  string
		action  string
		success bool
	}{
		module:  module,
		action:  action,
		success: success,
	})
}

func TestApply_DefaultPolicyLoadsRuntime(t *testing.T) {
	t.Parallel()

	runner := &fakeRunner{}
	manager, err := NewManager(runner, DefaultConfig(), zerolog.Nop())
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	called := false
	plan := NewPlan()
	plan.Add(ModuleMySQLUsers, "upsert-users", func(context.Context, repository.Store) error {
		called = true
		return nil
	})

	if err := manager.Apply(context.Background(), plan); err != nil {
		t.Fatalf("apply failed: %v", err)
	}

	if !called {
		t.Fatal("expected operation callback to run")
	}
	if len(runner.txCalls) != 1 {
		t.Fatalf("expected 1 transaction call, got %d", len(runner.txCalls))
	}
	if len(runner.execCalls) != 1 {
		t.Fatalf("expected 1 exec call, got %d", len(runner.execCalls))
	}
	if got, want := runner.execCalls[0], "load mysql users to runtime"; got != want {
		t.Fatalf("unexpected load query: got %q want %q", got, want)
	}
}

func TestApply_GlobalSaveToDisk(t *testing.T) {
	t.Parallel()

	cfg := DefaultConfig()
	cfg.SaveToDisk = true

	runner := &fakeRunner{}
	manager, err := NewManager(runner, cfg, zerolog.Nop())
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	plan := NewPlan()
	plan.Add(ModuleMySQLQueryRules, "upsert-rules", func(context.Context, repository.Store) error { return nil })

	if err := manager.Apply(context.Background(), plan); err != nil {
		t.Fatalf("apply failed: %v", err)
	}

	if len(runner.execCalls) != 2 {
		t.Fatalf("expected 2 exec calls, got %d", len(runner.execCalls))
	}
	if got, want := runner.execCalls[0], "load mysql query rules to runtime"; got != want {
		t.Fatalf("unexpected first query: got %q want %q", got, want)
	}
	if got, want := runner.execCalls[1], "save mysql query rules to disk"; got != want {
		t.Fatalf("unexpected second query: got %q want %q", got, want)
	}
}

func TestApply_ModuleOverrideSaveOnly(t *testing.T) {
	t.Parallel()

	cfg := DefaultConfig()
	cfg.Modules[ModuleMySQLUsers] = ModulePolicy{
		Enabled:       true,
		LoadToRuntime: false,
		SaveToDisk:    true,
	}

	runner := &fakeRunner{}
	manager, err := NewManager(runner, cfg, zerolog.Nop())
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	plan := NewPlan()
	plan.Add(ModuleMySQLUsers, "upsert-users", func(context.Context, repository.Store) error { return nil })

	if err := manager.Apply(context.Background(), plan); err != nil {
		t.Fatalf("apply failed: %v", err)
	}

	if len(runner.execCalls) != 1 {
		t.Fatalf("expected 1 exec call, got %d", len(runner.execCalls))
	}
	if got, want := runner.execCalls[0], "save mysql users to disk"; got != want {
		t.Fatalf("unexpected query: got %q want %q", got, want)
	}
}

func TestApply_DisabledModuleSkipsOperations(t *testing.T) {
	t.Parallel()

	cfg := DefaultConfig()
	cfg.Modules[ModuleMySQLUsers] = ModulePolicy{}

	runner := &fakeRunner{}
	manager, err := NewManager(runner, cfg, zerolog.Nop())
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	called := false
	plan := NewPlan()
	plan.Add(ModuleMySQLUsers, "upsert-users", func(context.Context, repository.Store) error {
		called = true
		return nil
	})

	if err := manager.Apply(context.Background(), plan); err != nil {
		t.Fatalf("apply failed: %v", err)
	}

	if called {
		t.Fatal("operation should not run when module is disabled")
	}
	if len(runner.txCalls) != 0 {
		t.Fatalf("expected no tx calls, got %d", len(runner.txCalls))
	}
	if len(runner.execCalls) != 0 {
		t.Fatalf("expected no exec calls, got %d", len(runner.execCalls))
	}
}

func TestApply_UnknownModuleReturnsError(t *testing.T) {
	t.Parallel()

	runner := &fakeRunner{}
	manager, err := NewManager(runner, DefaultConfig(), zerolog.Nop())
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	plan := NewPlan()
	plan.Add(Module("unknown"), "noop", func(context.Context, repository.Store) error { return nil })

	err = manager.Apply(context.Background(), plan)
	if err == nil {
		t.Fatal("expected error for unknown module")
	}
	if !strings.Contains(err.Error(), "unknown module") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestApply_PropagatesTxError(t *testing.T) {
	t.Parallel()

	runner := &fakeRunner{txErr: errors.New("tx failed")}
	manager, err := NewManager(runner, DefaultConfig(), zerolog.Nop())
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	plan := NewPlan()
	plan.Add(ModuleMySQLServers, "noop", func(context.Context, repository.Store) error { return nil })

	err = manager.Apply(context.Background(), plan)
	if err == nil {
		t.Fatal("expected tx error")
	}
	if !strings.Contains(err.Error(), "tx failed") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestApply_DryRunSkipsWritesAndEmitsDryRunObservation(t *testing.T) {
	t.Parallel()

	cfg := DefaultConfig()
	cfg.DryRun = true

	runner := &fakeRunner{}
	observer := &fakeObserver{}
	manager, err := NewManager(runner, cfg, zerolog.Nop(), observer)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	called := false
	plan := NewPlan()
	plan.Add(ModuleMySQLUsers, "upsert-users", func(context.Context, repository.Store) error {
		called = true
		return nil
	})

	if err := manager.Apply(context.Background(), plan); err != nil {
		t.Fatalf("apply failed: %v", err)
	}

	if called {
		t.Fatal("operation should not execute in dry-run mode")
	}
	if len(runner.txCalls) != 0 {
		t.Fatalf("expected no tx calls in dry-run mode, got %d", len(runner.txCalls))
	}
	if len(runner.execCalls) != 0 {
		t.Fatalf("expected no exec calls in dry-run mode, got %d", len(runner.execCalls))
	}
	if len(observer.calls) != 1 {
		t.Fatalf("expected one observer call, got %d", len(observer.calls))
	}
	if got, want := observer.calls[0].action, "dry_run"; got != want {
		t.Fatalf("unexpected observer action: got %q want %q", got, want)
	}
}
