package mysqlsource

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

type fakeChecker struct {
	results map[string]fakeCheckResult
}

type fakeCheckResult struct {
	superReadOnly bool
	err           error
}

func (f *fakeChecker) CheckSuperReadOnly(_ context.Context, node Node) (bool, error) {
	result, ok := f.results[node.Key()]
	if !ok {
		return false, errors.New("missing node result")
	}
	return result.superReadOnly, result.err
}

func TestTopologyProbeSingleWriter(t *testing.T) {
	t.Parallel()

	nodes := []Node{
		{Name: "db-1", Address: "10.0.0.1", Port: 3306},
		{Name: "db-2", Address: "10.0.0.2", Port: 3306},
	}

	checker := &fakeChecker{
		results: map[string]fakeCheckResult{
			nodes[0].Key(): {superReadOnly: false},
			nodes[1].Key(): {superReadOnly: true},
		},
	}
	probe, err := NewTopologyProbe(checker, zerolog.Nop())
	if err != nil {
		t.Fatalf("new probe: %v", err)
	}

	result, err := probe.Probe(context.Background(), nodes)
	if err != nil {
		t.Fatalf("probe failed: %v", err)
	}

	if got, want := result.Writer.Key(), nodes[0].Key(); got != want {
		t.Fatalf("writer mismatch: got %q want %q", got, want)
	}
	if len(result.Readers) != 1 {
		t.Fatalf("reader count mismatch: got %d want 1", len(result.Readers))
	}
	if result.FallbackReason != "" {
		t.Fatalf("unexpected fallback reason: %q", result.FallbackReason)
	}
}

func TestTopologyProbeMultipleWritersUsesDeterministicFallback(t *testing.T) {
	t.Parallel()

	nodes := []Node{
		{Name: "db-2", Address: "10.0.0.2", Port: 3306},
		{Name: "db-1", Address: "10.0.0.1", Port: 3306},
		{Name: "db-3", Address: "10.0.0.3", Port: 3306},
	}

	checker := &fakeChecker{
		results: map[string]fakeCheckResult{
			nodes[0].Key(): {superReadOnly: false},
			nodes[1].Key(): {superReadOnly: false},
			nodes[2].Key(): {superReadOnly: true},
		},
	}
	probe, err := NewTopologyProbe(checker, zerolog.Nop())
	if err != nil {
		t.Fatalf("new probe: %v", err)
	}

	result, err := probe.Probe(context.Background(), nodes)
	if err != nil {
		t.Fatalf("probe failed: %v", err)
	}

	if got, want := result.Writer.Name, "db-1"; got != want {
		t.Fatalf("writer mismatch: got %q want %q", got, want)
	}
	if result.FallbackReason == "" {
		t.Fatal("expected fallback reason for ambiguous writer set")
	}
}

func TestTopologyProbeAllReadersUsesFallbackWriter(t *testing.T) {
	t.Parallel()

	nodes := []Node{
		{Name: "db-b", Address: "10.0.0.2", Port: 3306},
		{Name: "db-a", Address: "10.0.0.1", Port: 3306},
	}

	checker := &fakeChecker{
		results: map[string]fakeCheckResult{
			nodes[0].Key(): {superReadOnly: true},
			nodes[1].Key(): {superReadOnly: true},
		},
	}
	probe, err := NewTopologyProbe(checker, zerolog.Nop())
	if err != nil {
		t.Fatalf("new probe: %v", err)
	}

	result, err := probe.Probe(context.Background(), nodes)
	if err != nil {
		t.Fatalf("probe failed: %v", err)
	}

	if got, want := result.Writer.Name, "db-a"; got != want {
		t.Fatalf("writer mismatch: got %q want %q", got, want)
	}
	if !strings.Contains(result.FallbackReason, "super_read_only=1") {
		t.Fatalf("unexpected fallback reason: %q", result.FallbackReason)
	}
}

func TestTopologyProbeFailsWhenAllNodesUnreachable(t *testing.T) {
	t.Parallel()

	nodes := []Node{
		{Name: "db-1", Address: "10.0.0.1", Port: 3306},
		{Name: "db-2", Address: "10.0.0.2", Port: 3306},
	}

	checker := &fakeChecker{
		results: map[string]fakeCheckResult{
			nodes[0].Key(): {err: errors.New("dial timeout")},
			nodes[1].Key(): {err: errors.New("dial timeout")},
		},
	}
	probe, err := NewTopologyProbe(checker, zerolog.Nop())
	if err != nil {
		t.Fatalf("new probe: %v", err)
	}

	_, err = probe.Probe(context.Background(), nodes)
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "failed for all nodes") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestNewSQLSuperReadOnlyCheckerRejectsInvalidTemplate(t *testing.T) {
	t.Parallel()

	_, err := NewSQLSuperReadOnlyChecker(SQLSuperReadOnlyCheckerConfig{
		DSNTemplate:      "agent@tcp(localhost:3306)/mysql",
		OperationTimeout: 0,
	}, zerolog.Nop())
	if err == nil {
		t.Fatal("expected error")
	}
}
