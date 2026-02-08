package state

import (
	"context"
	"database/sql"
	"sort"
	"time"
)

type UserRetentionStore struct {
	db *sql.DB
}

func NewUserRetentionStore(path string) (*UserRetentionStore, error) {
	db, err := OpenSQLite(path)
	if err != nil {
		return nil, err
	}

	store := &UserRetentionStore{db: db}
	if err := store.init(context.Background()); err != nil {
		_ = db.Close()
		return nil, err
	}
	return store, nil
}

func (s *UserRetentionStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *UserRetentionStore) TouchUsers(ctx context.Context, cluster string, usernames []string, seenAt time.Time) error {
	if len(usernames) == 0 {
		return nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO user_retention_state(cluster_name, username, last_seen_unix)
		VALUES (?, ?, ?)
		ON CONFLICT(cluster_name, username)
		DO UPDATE SET last_seen_unix = excluded.last_seen_unix
	`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	seenUnix := seenAt.UTC().Unix()
	for _, username := range dedupeAndSort(usernames) {
		if _, err := stmt.ExecContext(ctx, cluster, username, seenUnix); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	committed = true
	return nil
}

func (s *UserRetentionStore) EnsureUsers(ctx context.Context, cluster string, usernames []string, seenAt time.Time) error {
	if len(usernames) == 0 {
		return nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO user_retention_state(cluster_name, username, last_seen_unix)
		VALUES (?, ?, ?)
		ON CONFLICT(cluster_name, username)
		DO NOTHING
	`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	seenUnix := seenAt.UTC().Unix()
	for _, username := range dedupeAndSort(usernames) {
		if _, err := stmt.ExecContext(ctx, cluster, username, seenUnix); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	committed = true
	return nil
}

func (s *UserRetentionStore) ListExpiredUsers(ctx context.Context, cluster string, cutoff time.Time) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT username
		FROM user_retention_state
		WHERE cluster_name = ? AND last_seen_unix <= ?
		ORDER BY username
	`, cluster, cutoff.UTC().Unix())
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var users []string
	for rows.Next() {
		var username string
		if err := rows.Scan(&username); err != nil {
			return nil, err
		}
		users = append(users, username)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return users, nil
}

func (s *UserRetentionStore) RemoveUsers(ctx context.Context, cluster string, usernames []string) error {
	if len(usernames) == 0 {
		return nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	stmt, err := tx.PrepareContext(ctx, `
		DELETE FROM user_retention_state
		WHERE cluster_name = ? AND username = ?
	`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, username := range dedupeAndSort(usernames) {
		if _, err := stmt.ExecContext(ctx, cluster, username); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	committed = true
	return nil
}

func (s *UserRetentionStore) init(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS user_retention_state (
			cluster_name TEXT NOT NULL,
			username TEXT NOT NULL,
			last_seen_unix INTEGER NOT NULL,
			PRIMARY KEY (cluster_name, username)
		)
	`)
	return err
}

func dedupeAndSort(usernames []string) []string {
	seen := make(map[string]struct{}, len(usernames))
	out := make([]string, 0, len(usernames))
	for _, username := range usernames {
		if username == "" {
			continue
		}
		if _, ok := seen[username]; ok {
			continue
		}
		seen[username] = struct{}{}
		out = append(out, username)
	}
	sort.Strings(out)
	return out
}
