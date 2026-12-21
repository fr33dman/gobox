// Package postgres manages schema-scoped relay queries and delivery updates.
package postgres

import (
	"context"
	"fmt"

	"github.com/fr33dman/gobox/outbox/internal/postgres/sqlc"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// WithSchema scopes the outbox search path to a single transaction.
func WithSchema(ctx context.Context, pool *pgxpool.Pool, schema string, fn func(*sqlc.Queries) error) error {
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		q := sqlc.New(tx)
		path := "pg_catalog, " + pgx.Identifier{schema}.Sanitize() + ", pg_temp"
		if err := q.SetOutboxSearchPath(ctx, path); err != nil {
			return fmt.Errorf("set outbox search path: %w", err)
		}

		return fn(q)
	})
	if err != nil {
		return fmt.Errorf("run outbox transaction: %w", err)
	}

	return nil
}
