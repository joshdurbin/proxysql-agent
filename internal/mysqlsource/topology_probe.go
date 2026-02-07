package mysqlsource

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/rs/zerolog"
)

type Node struct {
	Name    string
	Address string
	Port    int
}

func (n Node) Key() string {
	return fmt.Sprintf("%s|%s|%d", strings.TrimSpace(n.Name), strings.TrimSpace(n.Address), n.Port)
}

type NodeState struct {
	Node          Node
	SuperReadOnly bool
	Err           error
}

type TopologyResult struct {
	Writer         Node
	Readers        []Node
	States         []NodeState
	FallbackReason string
}

type SuperReadOnlyChecker interface {
	CheckSuperReadOnly(ctx context.Context, node Node) (bool, error)
}

type SQLSuperReadOnlyCheckerConfig struct {
	DSNTemplate      string
	OperationTimeout time.Duration
}

type SQLSuperReadOnlyChecker struct {
	cfg    SQLSuperReadOnlyCheckerConfig
	logger zerolog.Logger
}

func NewSQLSuperReadOnlyChecker(cfg SQLSuperReadOnlyCheckerConfig, logger zerolog.Logger) (*SQLSuperReadOnlyChecker, error) {
	template := strings.TrimSpace(cfg.DSNTemplate)
	if template == "" {
		return nil, errors.New("mysql source dsn template cannot be empty")
	}
	if !strings.Contains(template, "%s") || !strings.Contains(template, "%d") {
		return nil, errors.New("mysql source dsn template must include %s host and %d port placeholders")
	}
	if cfg.OperationTimeout <= 0 {
		return nil, errors.New("mysql source operation timeout must be greater than zero")
	}
	return &SQLSuperReadOnlyChecker{
		cfg: SQLSuperReadOnlyCheckerConfig{
			DSNTemplate:      template,
			OperationTimeout: cfg.OperationTimeout,
		},
		logger: logger,
	}, nil
}

func (c *SQLSuperReadOnlyChecker) CheckSuperReadOnly(ctx context.Context, node Node) (bool, error) {
	if strings.TrimSpace(node.Address) == "" {
		return false, errors.New("node address cannot be empty")
	}
	if node.Port <= 0 {
		return false, errors.New("node port must be greater than zero")
	}

	dsn := fmt.Sprintf(c.cfg.DSNTemplate, node.Address, node.Port)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return false, err
	}
	defer db.Close()

	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(c.cfg.OperationTimeout)

	queryCtx, cancel := context.WithTimeout(ctx, c.cfg.OperationTimeout)
	defer cancel()

	var value int64
	if err := db.QueryRowContext(queryCtx, "SELECT @@super_read_only").Scan(&value); err != nil {
		return false, err
	}
	return value == 1, nil
}

type TopologyProbe struct {
	checker SuperReadOnlyChecker
	logger  zerolog.Logger
}

func NewTopologyProbe(checker SuperReadOnlyChecker, logger zerolog.Logger) (*TopologyProbe, error) {
	if checker == nil {
		return nil, errors.New("topology checker cannot be nil")
	}
	return &TopologyProbe{checker: checker, logger: logger}, nil
}

func (p *TopologyProbe) Probe(ctx context.Context, nodes []Node) (TopologyResult, error) {
	if len(nodes) == 0 {
		return TopologyResult{}, errors.New("topology probe requires at least one node")
	}

	states := make([]NodeState, 0, len(nodes))
	for _, node := range nodes {
		superReadOnly, err := p.checker.CheckSuperReadOnly(ctx, node)
		states = append(states, NodeState{
			Node:          node,
			SuperReadOnly: superReadOnly,
			Err:           err,
		})
	}

	result, err := deriveTopology(states)
	if err != nil {
		return TopologyResult{}, err
	}
	p.logProbeResult(result)
	return result, nil
}

func deriveTopology(states []NodeState) (TopologyResult, error) {
	healthy := make([]NodeState, 0, len(states))
	for _, state := range states {
		if state.Err == nil {
			healthy = append(healthy, state)
		}
	}
	if len(healthy) == 0 {
		return TopologyResult{}, errors.New("topology probe failed for all nodes")
	}

	sort.Slice(healthy, func(i, j int) bool {
		return healthy[i].Node.Key() < healthy[j].Node.Key()
	})

	writerCandidates := make([]NodeState, 0, len(healthy))
	for _, state := range healthy {
		if !state.SuperReadOnly {
			writerCandidates = append(writerCandidates, state)
		}
	}

	result := TopologyResult{
		States: append([]NodeState(nil), states...),
	}

	switch len(writerCandidates) {
	case 1:
		result.Writer = writerCandidates[0].Node
	case 0:
		result.Writer = healthy[0].Node
		result.FallbackReason = "all healthy nodes reported super_read_only=1; selected deterministic fallback writer"
	default:
		result.Writer = writerCandidates[0].Node
		result.FallbackReason = fmt.Sprintf("detected %d writer candidates; selected deterministic fallback writer", len(writerCandidates))
	}

	readers := make([]Node, 0, len(healthy))
	for _, state := range healthy {
		if state.Node.Key() == result.Writer.Key() {
			continue
		}
		readers = append(readers, state.Node)
	}
	sort.Slice(readers, func(i, j int) bool {
		return readers[i].Key() < readers[j].Key()
	})
	result.Readers = readers

	return result, nil
}

func (p *TopologyProbe) logProbeResult(result TopologyResult) {
	entry := p.logger.Info().
		Str("writer", result.Writer.Key()).
		Int("reader_count", len(result.Readers))
	if result.FallbackReason != "" {
		entry = p.logger.Warn().
			Str("writer", result.Writer.Key()).
			Int("reader_count", len(result.Readers)).
			Str("fallback_reason", result.FallbackReason)
	}
	entry.Msg("topology probe completed")
}
