package users

import (
	"context"
	"testing"

	"github.com/joshdurbin/proxysql-agent/internal/mysqlsource"
	"github.com/joshdurbin/proxysql-agent/internal/proxysql/promotion"
	"github.com/joshdurbin/proxysql-agent/internal/proxysql/repository"
	proxysqlsqlc "github.com/joshdurbin/proxysql-agent/internal/proxysql/sqlc"
	"github.com/rs/zerolog"
)

type fakeTxRunner struct {
	users []proxysqlsqlc.MysqlUser
}

func (f *fakeTxRunner) InTx(ctx context.Context, _ string, fn func(context.Context, repository.Store) error) error {
	return fn(ctx, &fakeStore{users: f.users})
}

type fakeStore struct {
	repository.Store
	users []proxysqlsqlc.MysqlUser
}

func (f *fakeStore) ListMainMySQLUsers(_ context.Context) ([]proxysqlsqlc.MysqlUser, error) {
	return append([]proxysqlsqlc.MysqlUser(nil), f.users...), nil
}

type fakeSource struct {
	users []SourceUser
	node  mysqlsource.Node
}

func (f *fakeSource) FetchUsers(_ context.Context, _ []mysqlsource.Node, _ bool) ([]SourceUser, mysqlsource.Node, error) {
	return append([]SourceUser(nil), f.users...), f.node, nil
}

type fakePromoter struct {
	applied []promotion.Plan
}

func (f *fakePromoter) Apply(_ context.Context, plan promotion.Plan) error {
	f.applied = append(f.applied, plan)
	return nil
}

func TestReconcileDeletesUsersMissingFromSourceImmediately(t *testing.T) {
	t.Parallel()

	runner := &fakeTxRunner{
		users: []proxysqlsqlc.MysqlUser{
			{
				Username:         "orphaned",
				Backend:          1,
				Password:         "hash",
				Active:           1,
				Frontend:         1,
				DefaultHostgroup: 1,
				DefaultSchema:    "",
				MaxConnections:   100,
			},
		},
	}
	source := &fakeSource{
		users: nil,
		node: mysqlsource.Node{
			Name:    "writer",
			Address: "127.0.0.1",
			Port:    3306,
		},
	}
	promoter := &fakePromoter{}

	reconciler, err := NewReconciler(
		runner,
		promoter,
		source,
		Policy{
			ClusterName:      "db-store-1",
			DefaultHostgroup: 1,
			DefaultMaxConn:   100,
		},
		zerolog.Nop(),
	)
	if err != nil {
		t.Fatalf("new reconciler: %v", err)
	}

	summary, err := reconciler.Reconcile(context.Background(), []mysqlsource.Node{
		{Name: "writer", Address: "127.0.0.1", Port: 3306},
	})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	if got, want := summary.Deletes, 1; got != want {
		t.Fatalf("delete count mismatch: got %d want %d", got, want)
	}
	if got, want := summary.Upserts, 0; got != want {
		t.Fatalf("upsert count mismatch: got %d want %d", got, want)
	}
	if got, want := len(promoter.applied), 1; got != want {
		t.Fatalf("applied plan count mismatch: got %d want %d", got, want)
	}
	if got, want := len(promoter.applied[0].Operations), 1; got != want {
		t.Fatalf("operation count mismatch: got %d want %d", got, want)
	}
	if got, want := promoter.applied[0].Operations[0].Name, "delete-main-mysql-user-orphaned"; got != want {
		t.Fatalf("operation name mismatch: got %q want %q", got, want)
	}
}

func TestReconcilePlansUpsertForChangedUser(t *testing.T) {
	t.Parallel()

	runner := &fakeTxRunner{
		users: []proxysqlsqlc.MysqlUser{
			{
				Username:         "app",
				Backend:          1,
				Password:         "old",
				Active:           1,
				Frontend:         1,
				DefaultHostgroup: 1,
				DefaultSchema:    "",
				MaxConnections:   100,
			},
		},
	}
	source := &fakeSource{
		users: []SourceUser{
			{Username: "app", Password: "new"},
		},
		node: mysqlsource.Node{
			Name:    "writer",
			Address: "127.0.0.1",
			Port:    3306,
		},
	}
	promoter := &fakePromoter{}

	reconciler, err := NewReconciler(
		runner,
		promoter,
		source,
		Policy{
			ClusterName:      "db-store-1",
			DefaultHostgroup: 1,
			DefaultMaxConn:   100,
		},
		zerolog.Nop(),
	)
	if err != nil {
		t.Fatalf("new reconciler: %v", err)
	}

	summary, err := reconciler.Reconcile(context.Background(), []mysqlsource.Node{
		{Name: "writer", Address: "127.0.0.1", Port: 3306},
	})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	if got, want := summary.Upserts, 1; got != want {
		t.Fatalf("upsert count mismatch: got %d want %d", got, want)
	}
	if got, want := summary.Deletes, 0; got != want {
		t.Fatalf("delete count mismatch: got %d want %d", got, want)
	}
	if got, want := len(promoter.applied), 1; got != want {
		t.Fatalf("applied plan count mismatch: got %d want %d", got, want)
	}
	if got, want := len(promoter.applied[0].Operations), 1; got != want {
		t.Fatalf("operation count mismatch: got %d want %d", got, want)
	}
	if got, want := promoter.applied[0].Operations[0].Name, "upsert-main-mysql-user-app"; got != want {
		t.Fatalf("operation name mismatch: got %q want %q", got, want)
	}
}

var _ TxRunner = (*fakeTxRunner)(nil)
var _ Source = (*fakeSource)(nil)
var _ PromotionApplier = (*fakePromoter)(nil)
var _ repository.Store = (*fakeStore)(nil)
