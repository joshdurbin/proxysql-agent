package queryrules

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"

	"github.com/joshdurbin/proxysql-agent/internal/proxysql/promotion"
	"github.com/joshdurbin/proxysql-agent/internal/proxysql/repository"
	proxysqlsqlc "github.com/joshdurbin/proxysql-agent/internal/proxysql/sqlc"
)

type CurrentState struct {
	Rules []proxysqlsqlc.MysqlQueryRule
}

type Summary struct {
	Upserts int
	Deletes int
}

func BuildPlan(current CurrentState, desired DesiredState) (promotion.Plan, Summary) {
	plan := promotion.NewPlan()
	summary := Summary{}

	currentManaged := make(map[int32]proxysqlsqlc.MysqlQueryRule)
	for _, rule := range current.Rules {
		if !isManagedComment(rule.Comment) {
			continue
		}
		currentManaged[rule.RuleID] = rule
	}

	desiredByID := make(map[int32]proxysqlsqlc.UpsertMainMySQLQueryRuleParams, len(desired.Rules))
	for _, rule := range desired.Rules {
		desiredByID[rule.RuleID] = rule
	}

	desiredIDs := make([]int32, 0, len(desiredByID))
	for id := range desiredByID {
		desiredIDs = append(desiredIDs, id)
	}
	sort.Slice(desiredIDs, func(i, j int) bool { return desiredIDs[i] < desiredIDs[j] })

	for _, id := range desiredIDs {
		desiredRule := desiredByID[id]
		currentRule, exists := currentManaged[id]
		if exists && queryRulesEqual(currentRule, desiredRule) {
			continue
		}
		row := desiredRule
		plan.Add(promotion.ModuleMySQLQueryRules, fmt.Sprintf("upsert-main-mysql-query-rule-%d", id), func(ctx context.Context, q repository.Store) error {
			return q.UpsertMainMySQLQueryRule(ctx, row)
		})
		summary.Upserts++
	}

	currentIDs := make([]int32, 0, len(currentManaged))
	for id := range currentManaged {
		currentIDs = append(currentIDs, id)
	}
	sort.Slice(currentIDs, func(i, j int) bool { return currentIDs[i] < currentIDs[j] })

	for _, id := range currentIDs {
		if _, exists := desiredByID[id]; exists {
			continue
		}
		deleteID := id
		plan.Add(promotion.ModuleMySQLQueryRules, fmt.Sprintf("delete-main-mysql-query-rule-%d", id), func(ctx context.Context, q repository.Store) error {
			return q.DeleteMainMySQLQueryRule(ctx, deleteID)
		})
		summary.Deletes++
	}

	return plan, summary
}

func isManagedComment(comment string) bool {
	comment = strings.TrimSpace(comment)
	return strings.HasPrefix(comment, managedCommentPrefix)
}

func queryRulesEqual(current proxysqlsqlc.MysqlQueryRule, desired proxysqlsqlc.UpsertMainMySQLQueryRuleParams) bool {
	return current.Active == desired.Active &&
		nullStringEq(current.Username, desired.Username) &&
		nullStringEq(current.Schemaname, desired.Schemaname) &&
		nullStringEq(current.ProxyAddr, desired.ProxyAddr) &&
		nullStringEq(current.Digest, desired.Digest) &&
		nullStringEq(current.MatchDigest, desired.MatchDigest) &&
		nullInt32Eq(current.DestinationHostgroup, desired.DestinationHostgroup) &&
		nullInt32Eq(current.CacheTtl, desired.CacheTtl) &&
		current.Apply == desired.Apply &&
		current.Comment == desired.Comment
}

func nullStringEq(a, b sql.NullString) bool {
	if a.Valid != b.Valid {
		return false
	}
	if !a.Valid {
		return true
	}
	return a.String == b.String
}

func nullInt32Eq(a, b sql.NullInt32) bool {
	if a.Valid != b.Valid {
		return false
	}
	if !a.Valid {
		return true
	}
	return a.Int32 == b.Int32
}
