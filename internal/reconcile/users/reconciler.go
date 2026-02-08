package users

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/joshdurbin/proxysql-agent/internal/mysqlsource"
	"github.com/joshdurbin/proxysql-agent/internal/proxysql/promotion"
	"github.com/joshdurbin/proxysql-agent/internal/proxysql/repository"
	proxysqlsqlc "github.com/joshdurbin/proxysql-agent/internal/proxysql/sqlc"
	"github.com/rs/zerolog"
)

type TxRunner interface {
	InTx(ctx context.Context, operation string, fn func(context.Context, repository.Store) error) error
}

type PromotionApplier interface {
	Apply(ctx context.Context, plan promotion.Plan) error
}

type DryRunApplier interface {
	IsDryRun() bool
}

type RetentionStore interface {
	TouchUsers(ctx context.Context, cluster string, usernames []string, seenAt time.Time) error
	EnsureUsers(ctx context.Context, cluster string, usernames []string, seenAt time.Time) error
	ListExpiredUsers(ctx context.Context, cluster string, cutoff time.Time) ([]string, error)
	RemoveUsers(ctx context.Context, cluster string, usernames []string) error
}

type Summary struct {
	SourceNode  string
	Upserts     int
	Deletes     int
	SourceUsers int
}

type Reconciler struct {
	runner   TxRunner
	promoter PromotionApplier
	source   Source
	store    RetentionStore
	policy   Policy
	logger   zerolog.Logger
}

func NewReconciler(runner TxRunner, promoter PromotionApplier, source Source, store RetentionStore, policy Policy, logger zerolog.Logger) (*Reconciler, error) {
	if runner == nil {
		return nil, errors.New("tx runner cannot be nil")
	}
	if promoter == nil {
		return nil, errors.New("promotion applier cannot be nil")
	}
	if source == nil {
		return nil, errors.New("user source cannot be nil")
	}
	if store == nil {
		return nil, errors.New("user state store cannot be nil")
	}
	if strings.TrimSpace(policy.ClusterName) == "" {
		return nil, errors.New("policy cluster name cannot be empty")
	}
	if policy.RetentionTTL < 0 {
		return nil, errors.New("policy retention ttl cannot be negative")
	}

	return &Reconciler{
		runner:   runner,
		promoter: promoter,
		source:   source,
		store:    store,
		policy:   policy,
		logger:   logger,
	}, nil
}

func (r *Reconciler) Reconcile(ctx context.Context, nodes []mysqlsource.Node) (Summary, error) {
	if len(nodes) == 0 {
		return Summary{}, errors.New("cannot run user reconcile with no mysql nodes")
	}

	sourceUsers, sourceNode, err := r.source.FetchUsers(ctx, nodes, r.policy.WriterPriority)
	if err != nil {
		return Summary{}, fmt.Errorf("fetch source mysql users: %w", err)
	}

	now := time.Now().UTC()
	sourceUsernames := make([]string, 0, len(sourceUsers))
	desiredByUsername := make(map[string]proxysqlsqlc.UpsertMainMySQLUserParams, len(sourceUsers))
	for _, user := range sourceUsers {
		if strings.TrimSpace(user.Username) == "" {
			continue
		}
		hostgroup, maxConn := r.policy.Resolve(user.Username)
		sourceUsernames = append(sourceUsernames, user.Username)
		desiredByUsername[user.Username] = proxysqlsqlc.UpsertMainMySQLUserParams{
			Username:         user.Username,
			Backend:          1,
			Password:         user.Password,
			Active:           1,
			Frontend:         1,
			DefaultHostgroup: hostgroup,
			DefaultSchema:    "",
			MaxConnections:   maxConn,
		}
	}
	sort.Strings(sourceUsernames)

	if err := r.store.TouchUsers(ctx, r.policy.ClusterName, sourceUsernames, now); err != nil {
		return Summary{}, fmt.Errorf("touch seen users in retention store: %w", err)
	}

	currentUsers, err := r.listCurrentUsers(ctx)
	if err != nil {
		return Summary{}, err
	}

	missingUsers := make([]string, 0, len(currentUsers))
	for _, current := range currentUsers {
		if _, exists := desiredByUsername[current.Username]; !exists {
			missingUsers = append(missingUsers, current.Username)
		}
	}
	if err := r.store.EnsureUsers(ctx, r.policy.ClusterName, missingUsers, now); err != nil {
		return Summary{}, fmt.Errorf("ensure missing users in retention store: %w", err)
	}

	cutoff := now.Add(-r.policy.RetentionTTL)
	expired, err := r.store.ListExpiredUsers(ctx, r.policy.ClusterName, cutoff)
	if err != nil {
		return Summary{}, fmt.Errorf("list expired users from retention store: %w", err)
	}
	expiredSet := make(map[string]struct{}, len(expired))
	for _, username := range expired {
		expiredSet[username] = struct{}{}
	}

	plan := promotion.NewPlan()
	summary := Summary{
		SourceNode:  sourceNode.Key(),
		SourceUsers: len(desiredByUsername),
	}

	desiredNames := make([]string, 0, len(desiredByUsername))
	for username := range desiredByUsername {
		desiredNames = append(desiredNames, username)
	}
	sort.Strings(desiredNames)

	currentByUsername := make(map[string]proxysqlsqlc.MysqlUser, len(currentUsers))
	for _, current := range currentUsers {
		currentByUsername[current.Username] = current
	}

	for _, username := range desiredNames {
		desired := desiredByUsername[username]
		current, exists := currentByUsername[username]
		if exists && mysqlUsersEqual(current, desired) {
			continue
		}
		row := desired
		plan.Add(promotion.ModuleMySQLUsers, "upsert-main-mysql-user-"+username, func(ctx context.Context, q repository.Store) error {
			return q.UpsertMainMySQLUser(ctx, row)
		})
		summary.Upserts++
	}

	deleteCandidates := make([]string, 0, len(currentUsers))
	for _, current := range currentUsers {
		if _, inSource := desiredByUsername[current.Username]; inSource {
			continue
		}
		if _, isExpired := expiredSet[current.Username]; !isExpired {
			continue
		}
		deleteCandidates = append(deleteCandidates, current.Username)
	}
	sort.Strings(deleteCandidates)

	for _, username := range deleteCandidates {
		deleteArg := proxysqlsqlc.DeleteMainMySQLUserParams{Username: username}
		plan.Add(promotion.ModuleMySQLUsers, "delete-main-mysql-user-"+username, func(ctx context.Context, q repository.Store) error {
			return q.DeleteMainMySQLUser(ctx, deleteArg)
		})
		summary.Deletes++
	}

	if len(plan.Operations) == 0 {
		r.logger.Info().
			Str("source_node", summary.SourceNode).
			Int("source_users", summary.SourceUsers).
			Msg("user reconcile found no changes")
		return summary, nil
	}

	if err := r.promoter.Apply(ctx, plan); err != nil {
		return Summary{}, fmt.Errorf("apply user reconcile plan: %w", err)
	}

	if dryRunAware, ok := r.promoter.(DryRunApplier); ok && dryRunAware.IsDryRun() {
		r.logger.Info().
			Int("delete_candidates", len(deleteCandidates)).
			Msg("dry-run enabled; skipping retention-store removal for deleted users")
		return summary, nil
	}

	if err := r.store.RemoveUsers(ctx, r.policy.ClusterName, deleteCandidates); err != nil {
		r.logger.Warn().Err(err).Msg("failed to remove deleted users from retention store")
	}

	r.logger.Info().
		Str("source_node", summary.SourceNode).
		Int("source_users", summary.SourceUsers).
		Int("upserts", summary.Upserts).
		Int("deletes", summary.Deletes).
		Msg("user reconcile applied")

	return summary, nil
}

func (r *Reconciler) listCurrentUsers(ctx context.Context) ([]proxysqlsqlc.MysqlUser, error) {
	var users []proxysqlsqlc.MysqlUser
	err := r.runner.InTx(ctx, "read-current-mysql-users", func(txCtx context.Context, q repository.Store) error {
		var err error
		users, err = q.ListMainMySQLUsers(txCtx)
		if err != nil {
			return fmt.Errorf("list main mysql users: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return users, nil
}

func mysqlUsersEqual(current proxysqlsqlc.MysqlUser, desired proxysqlsqlc.UpsertMainMySQLUserParams) bool {
	return current.Backend == desired.Backend &&
		current.Password == desired.Password &&
		current.Active == desired.Active &&
		current.Frontend == desired.Frontend &&
		current.DefaultHostgroup == desired.DefaultHostgroup &&
		current.DefaultSchema == desired.DefaultSchema &&
		current.MaxConnections == desired.MaxConnections
}
