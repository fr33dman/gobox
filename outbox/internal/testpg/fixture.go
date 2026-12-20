//go:build integration

// Package testpg owns PostgreSQL resources for integration tests.
package testpg

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
)

// NewSchema opens the disposable test database and creates an isolated schema.
// Cleanup is registered only after creation succeeds, so preexisting schemas are safe.
func NewSchema(tb testing.TB, schema string) *pgxpool.Pool {
	tb.Helper()

	dsn := os.Getenv("GOBOX_TEST_DATABASE_URL")
	if dsn == "" {
		tb.Fatal("set GOBOX_TEST_DATABASE_URL to a disposable database with logical decoding")
	}

	pool, err := pgxpool.New(tb.Context(), dsn)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(pool.Close)

	name := pgx.Identifier{schema}.Sanitize()
	Exec(tb, pool, "CREATE SCHEMA "+name)
	Cleanup(tb, pool, "DROP SCHEMA "+name+" CASCADE")

	return pool
}

// NewOutbox applies the embedded migrations in a fresh schema. The pool
// retains its original search path so tests exercise schema selection.
func NewOutbox(tb testing.TB, schema string) *pgxpool.Pool {
	tb.Helper()

	pool := NewSchema(tb, schema)
	cfg := pool.Config().ConnConfig.Copy()
	cfg.RuntimeParams["search_path"] = pgx.Identifier{schema}.Sanitize()

	db := stdlib.OpenDB(*cfg)
	defer func() { _ = db.Close() }()

	migrations := outbox.Configuration{GooseTableName: "goose_db_version_outbox"}
	if err := outbox.MigrateOutboxTable(tb.Context(), db, migrations); err != nil {
		tb.Fatal(err)
	}

	return pool
}

// Exec runs one fixture setup step.
func Exec(tb testing.TB, pool *pgxpool.Pool, query string, args ...any) {
	tb.Helper()

	ctx, cancel := context.WithTimeout(tb.Context(), 5*time.Second)
	defer cancel()

	if _, err := pool.Exec(ctx, query, args...); err != nil {
		tb.Fatal(err)
	}
}

// Cleanup releases a database resource after the test context has expired.
func Cleanup(tb testing.TB, pool *pgxpool.Pool, query string) {
	tb.Helper()

	tb.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if _, err := pool.Exec(ctx, query); err != nil {
			tb.Error(err)
		}
	})
}
