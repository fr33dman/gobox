// Package postgres manages isolated outbox workloads and PostgreSQL measurements.
package postgres

import (
	"context"

	"github.com/fr33dman/gobox"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Client scopes test operations to a single schema.
type Client struct {
	pool   *pgxpool.Pool
	schema string
}

// New creates a pool with the test schema as its search path.
func New(ctx context.Context, dsn, schema string) (*Client, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	// Scope every connection, including the migration connection, to this test schema.
	cfg.ConnConfig.RuntimeParams["search_path"] = pgx.Identifier{schema}.Sanitize()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}

	return &Client{
		pool:   pool,
		schema: schema,
	}, nil
}

// Close releases the connection pool.
func (c *Client) Close() {
	c.pool.Close()
}

// EventID converts the event ID to a UUID for SQL queries and Kafka header comparisons.
func EventID(event gobox.Event) pgtype.UUID {
	return pgtype.UUID{Bytes: event.Id, Valid: true}
}
