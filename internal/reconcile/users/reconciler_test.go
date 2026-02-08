package users

import (
	"context"
	"testing"
	"time"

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

type fakeRetentionStore struct {
	expired      []string
	removeCalled bool
}

func (f *fakeRetentionStore) TouchUsers(_ context.Context, _ string, _ []string, _ time.Time) error {
	return nil
}

func (f *fakeRetentionStore) EnsureUsers(_ context.Context, _ string, _ []string, _ time.Time) error {
	return nil
}

func (f *fakeRetentionStore) ListExpiredUsers(_ context.Context, _ string, _ time.Time) ([]string, error) {
	return append([]string(nil), f.expired...), nil
}

func (f *fakeRetentionStore) RemoveUsers(_ context.Context, _ string, _ []string) error {
	f.removeCalled = true
	return nil
}

type fakePromoter struct {
	dryRun bool
}

func (f *fakePromoter) Apply(_ context.Context, _ promotion.Plan) error {
	return nil
}

func (f *fakePromoter) IsDryRun() bool {
	return f.dryRun
}

func TestReconcileSkipsRetentionRemovalInDryRun(t *testing.T) {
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
	store := &fakeRetentionStore{expired: []string{"orphaned"}}
	promoter := &fakePromoter{dryRun: true}

	reconciler, err := NewReconciler(
		runner,
		promoter,
		source,
		store,
		Policy{
			ClusterName:      "db-store-1",
			RetentionTTL:     time.Hour,
			DefaultHostgroup: 1,
			DefaultMaxConn:   100,
		},
		zerolog.Nop(),
	)
	if err != nil {
		t.Fatalf("new reconciler: %v", err)
	}

	_, err = reconciler.Reconcile(context.Background(), []mysqlsource.Node{
		{Name: "writer", Address: "127.0.0.1", Port: 3306},
	})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	if store.removeCalled {
		t.Fatal("expected RemoveUsers not to be called in dry-run mode")
	}
}

func TestReconcileRemovesRetentionStateWhenNotDryRun(t *testing.T) {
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
	store := &fakeRetentionStore{expired: []string{"orphaned"}}
	promoter := &fakePromoter{dryRun: false}

	reconciler, err := NewReconciler(
		runner,
		promoter,
		source,
		store,
		Policy{
			ClusterName:      "db-store-1",
			RetentionTTL:     time.Hour,
			DefaultHostgroup: 1,
			DefaultMaxConn:   100,
		},
		zerolog.Nop(),
	)
	if err != nil {
		t.Fatalf("new reconciler: %v", err)
	}

	_, err = reconciler.Reconcile(context.Background(), []mysqlsource.Node{
		{Name: "writer", Address: "127.0.0.1", Port: 3306},
	})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	if !store.removeCalled {
		t.Fatal("expected RemoveUsers to be called when not in dry-run mode")
	}
}

var _ TxRunner = (*fakeTxRunner)(nil)
var _ Source = (*fakeSource)(nil)
var _ RetentionStore = (*fakeRetentionStore)(nil)
var _ PromotionApplier = (*fakePromoter)(nil)
var _ DryRunApplier = (*fakePromoter)(nil)
var _ repository.Store = (*fakeStore)(nil)
