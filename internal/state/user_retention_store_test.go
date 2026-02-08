package state

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestUserRetentionStoreLifecycle(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "users-state.db")
	store, err := NewUserRetentionStore(path)
	if err != nil {
		t.Fatalf("new user retention store: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	cluster := "db-store-1"
	now := time.Now().UTC()

	if err := store.TouchUsers(ctx, cluster, []string{"alice", "bob"}, now); err != nil {
		t.Fatalf("touch users: %v", err)
	}
	if err := store.EnsureUsers(ctx, cluster, []string{"carol"}, now.Add(-2*time.Hour)); err != nil {
		t.Fatalf("ensure users: %v", err)
	}

	expired, err := store.ListExpiredUsers(ctx, cluster, now.Add(-90*time.Minute))
	if err != nil {
		t.Fatalf("list expired: %v", err)
	}
	if len(expired) != 1 || expired[0] != "carol" {
		t.Fatalf("unexpected expired users: %+v", expired)
	}

	if err := store.RemoveUsers(ctx, cluster, []string{"carol"}); err != nil {
		t.Fatalf("remove users: %v", err)
	}
	expired, err = store.ListExpiredUsers(ctx, cluster, now.Add(24*time.Hour))
	if err != nil {
		t.Fatalf("list expired after remove: %v", err)
	}
	if len(expired) != 2 {
		t.Fatalf("unexpected expired count after remove: %d", len(expired))
	}
}
