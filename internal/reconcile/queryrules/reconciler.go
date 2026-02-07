package queryrules

import (
	"context"
	"errors"
	"fmt"

	"github.com/joshdurbin/proxysql-agent/internal/proxysql/promotion"
	proxysqlsqlc "github.com/joshdurbin/proxysql-agent/internal/proxysql/sqlc"
	"github.com/rs/zerolog"
)

type TxRunner interface {
	InTx(ctx context.Context, operation string, fn func(context.Context, proxysqlsqlc.Querier) error) error
}

type PromotionApplier interface {
	Apply(ctx context.Context, plan promotion.Plan) error
}

type Reconciler struct {
	runner   TxRunner
	promoter PromotionApplier
	logger   zerolog.Logger
}

func NewReconciler(runner TxRunner, promoter PromotionApplier, logger zerolog.Logger) (*Reconciler, error) {
	if runner == nil {
		return nil, errors.New("tx runner cannot be nil")
	}
	if promoter == nil {
		return nil, errors.New("promotion applier cannot be nil")
	}
	return &Reconciler{
		runner:   runner,
		promoter: promoter,
		logger:   logger,
	}, nil
}

func (r *Reconciler) Reconcile(ctx context.Context, desired DesiredState) (Summary, error) {
	current, err := r.readCurrentState(ctx)
	if err != nil {
		return Summary{}, err
	}

	plan, summary := BuildPlan(current, desired)
	if len(plan.Operations) == 0 {
		r.logger.Info().Msg("query rule reconcile found no changes")
		return summary, nil
	}

	if err := r.promoter.Apply(ctx, plan); err != nil {
		return Summary{}, fmt.Errorf("apply query rule reconcile plan: %w", err)
	}

	r.logger.Info().
		Int("upserts", summary.Upserts).
		Int("deletes", summary.Deletes).
		Msg("query rule reconcile applied")
	return summary, nil
}

func (r *Reconciler) readCurrentState(ctx context.Context) (CurrentState, error) {
	var current CurrentState
	err := r.runner.InTx(ctx, "read-current-query-rules", func(txCtx context.Context, q proxysqlsqlc.Querier) error {
		var err error
		current.Rules, err = q.ListMainMySQLQueryRules(txCtx)
		if err != nil {
			return fmt.Errorf("list main mysql query rules: %w", err)
		}
		return nil
	})
	if err != nil {
		return CurrentState{}, err
	}
	return current, nil
}
