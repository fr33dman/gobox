// Package postgres manages isolated outbox workloads and PostgreSQL measurements.
package postgres

import (
	"context"

	"github.com/fr33dman/gobox"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

const migrationTable = "goose_db_version_outbox"

type transactionOutcome bool

// Transaction outcomes for fixture writes.
const (
	CommitTransaction   transactionOutcome = true
	RollbackTransaction transactionOutcome = false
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

// WriteEvents writes a batch through the public outbox API and commits or rolls it back as requested.
func (c *Client) WriteEvents(ctx context.Context, events []gobox.Event, outcome transactionOutcome) ([]gobox.Event, error) {
	// Keep every event in the same transaction. The defer also rolls back early failures.
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	stored, err := insertEvents(ctx, tx, events)
	if err != nil {
		return nil, err
	}

	// Finish the batch with the transaction outcome requested by the scenario.
	if outcome == CommitTransaction {
		err = tx.Commit(ctx)
		if err != nil {
			return nil, err
		}
	} else {
		err = tx.Rollback(ctx)
		if err != nil {
			return nil, err
		}
	}

	return stored, nil
}

// insertEvents writes the events in order and returns their assigned IDs.
func insertEvents(ctx context.Context, tx pgx.Tx, events []gobox.Event) ([]gobox.Event, error) {
	// Use the public writer and collect the assigned IDs in fixture order.
	writer := gobox.NewOutbox(tx)
	stored := make([]gobox.Event, 0, len(events))
	for _, event := range events {
		saved, err := writer.Produce(ctx, event)
		if err != nil {
			return nil, err
		}
		stored = append(stored, saved)
	}

	return stored, nil
}

// OutboxExists reports whether the given event is present in the test schema.
func (c *Client) OutboxExists(ctx context.Context, event gobox.Event) (bool, error) {
	var exists bool
	err := c.pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM outbox WHERE id = $1)", EventID(event)).Scan(&exists)
	return exists, err
}

// EventPublished reports whether polling saved delivery progress for this event.
func (c *Client) EventPublished(ctx context.Context, event gobox.Event) (bool, error) {
	var published bool
	err := c.pool.QueryRow(ctx, "SELECT published_at IS NOT NULL FROM outbox WHERE id = $1",
		EventID(event)).Scan(&published)
	return published, err
}

// CurrentWALPosition returns the watermark before the fixture is committed.
func (c *Client) CurrentWALPosition(ctx context.Context) (string, error) {
	var lsn string
	err := c.pool.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&lsn)
	return lsn, err
}

// ReplicationAdvancedPast checks whether the scenario's slot moved past the watermark.
func (c *Client) ReplicationAdvancedPast(ctx context.Context, watermark string) (bool, error) {
	var advanced bool
	err := c.pool.QueryRow(ctx, `SELECT confirmed_flush_lsn > $2::text::pg_lsn
		FROM pg_replication_slots WHERE slot_name = $1`, c.schema, watermark).Scan(&advanced)
	return advanced, err
}

// EventID converts the event ID to a UUID for SQL queries and Kafka header comparisons.
func EventID(event gobox.Event) pgtype.UUID {
	return pgtype.UUID{Bytes: event.Id, Valid: true}
}
