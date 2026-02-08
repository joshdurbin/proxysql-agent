package repository

import (
	"context"
	"database/sql"
)

// SQLTransactionClient is the minimal SQL client contract needed for transaction-scoped sqlc execution.
type SQLTransactionClient interface {
	WithTx(ctx context.Context, operation string, fn func(context.Context, *sql.Tx) error) error
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// SQLCTxRunner runs callbacks with a transaction-bound sqlc querier.
type SQLCTxRunner struct {
	client SQLTransactionClient
}

func NewSQLCTxRunner(client SQLTransactionClient) *SQLCTxRunner {
	return &SQLCTxRunner{client: client}
}

func (r *SQLCTxRunner) InTx(ctx context.Context, operation string, fn func(context.Context, Store) error) error {
	return r.client.WithTx(ctx, operation, func(txCtx context.Context, tx *sql.Tx) error {
		return fn(txCtx, NewSQLCStore(tx))
	})
}

func (r *SQLCTxRunner) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return r.client.ExecContext(ctx, query, args...)
}
