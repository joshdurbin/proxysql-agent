package queryrules

import (
	"database/sql"
	"testing"

	"github.com/joshdurbin/proxysql-agent/internal/proxysql/promotion"
	proxysqlsqlc "github.com/joshdurbin/proxysql-agent/internal/proxysql/sqlc"
)

func TestBuildPlanManagesOnlyAgentOwnedRules(t *testing.T) {
	t.Parallel()

	current := CurrentState{
		Rules: []proxysqlsqlc.MysqlQueryRule{
			{
				RuleID:      100,
				Active:      1,
				MatchDigest: sql.NullString{String: "^SELECT 1", Valid: true},
				Apply:       1,
				Comment:     managedCommentPrefix + " cluster=db-store-1 key=a old",
			},
			{
				RuleID:  101,
				Active:  1,
				Digest:  sql.NullString{String: "0xABC", Valid: true},
				Apply:   1,
				Comment: managedCommentPrefix + " cluster=db-store-1 key=b old",
			},
			{
				RuleID:      9999,
				Active:      1,
				MatchDigest: sql.NullString{String: "^SELECT NOW()", Valid: true},
				Apply:       1,
				Comment:     "legacy-unmanaged-rule",
			},
		},
	}

	desired := DesiredState{
		Rules: []proxysqlsqlc.UpsertMainMySQLQueryRuleParams{
			{
				RuleID:      100,
				Active:      1,
				MatchDigest: sql.NullString{String: "^SELECT 1", Valid: true},
				Apply:       1,
				Comment:     managedCommentPrefix + " cluster=db-store-1 key=a old",
			},
			{
				RuleID:               102,
				Active:               1,
				Digest:               sql.NullString{String: "0xDEF", Valid: true},
				DestinationHostgroup: sql.NullInt32{Int32: 2, Valid: true},
				Apply:                1,
				Comment:              managedCommentPrefix + " cluster=db-store-1 key=c new",
			},
		},
	}

	plan, summary := BuildPlan(current, desired)

	if got, want := summary.Upserts, 1; got != want {
		t.Fatalf("upserts mismatch: got %d want %d", got, want)
	}
	if got, want := summary.Deletes, 1; got != want {
		t.Fatalf("deletes mismatch: got %d want %d", got, want)
	}
	if got, want := len(plan.Operations), 2; got != want {
		t.Fatalf("operation count mismatch: got %d want %d", got, want)
	}

	for _, op := range plan.Operations {
		if op.Module != promotion.ModuleMySQLQueryRules {
			t.Fatalf("unexpected module in plan: %s", op.Module)
		}
	}
}
