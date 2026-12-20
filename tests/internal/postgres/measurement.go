package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/jackc/pgx/v5/pgtype"
)

// BatchMeasurement records both client-side durations and the server commit timestamp.
type BatchMeasurement struct {
	Events      []outbox.Event
	CommittedAt time.Time
	Commit      time.Duration
	Transaction time.Duration
}

// CheckCommitTimestamps checks the server setting before starting a measured workload.
func (c *Client) CheckCommitTimestamps(ctx context.Context) error {
	var enabled bool
	if err := c.pool.QueryRow(ctx, "SELECT current_setting('track_commit_timestamp')::boolean").Scan(&enabled); err != nil {
		return err
	}
	if !enabled {
		return errors.New("benchmark requires PostgreSQL track_commit_timestamp=on")
	}
	return nil
}

// WriteMeasuredBatch measures BEGIN through COMMIT and the COMMIT call separately.
func (c *Client) WriteMeasuredBatch(ctx context.Context, events []outbox.Event) (BatchMeasurement, error) {
	startedAt := time.Now()
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return BatchMeasurement{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	stored, err := insertEvents(ctx, tx, events)
	if err != nil {
		return BatchMeasurement{}, err
	}

	// Capture the original transaction ID before the relay can update an outbox row.
	var xid string
	if err := tx.QueryRow(ctx, "SELECT (pg_current_xact_id()::xid)::text").Scan(&xid); err != nil {
		return BatchMeasurement{}, err
	}

	commitStartedAt := time.Now()
	if err := tx.Commit(ctx); err != nil {
		return BatchMeasurement{}, err
	}
	finishedAt := time.Now()

	// Resolve the server timestamp outside both duration measurements.
	var committed pgtype.Timestamptz
	err = c.pool.QueryRow(ctx, "SELECT pg_xact_commit_timestamp($1::text::xid)", xid).Scan(&committed)
	if err != nil {
		return BatchMeasurement{}, err
	}
	if !committed.Valid {
		return BatchMeasurement{}, fmt.Errorf("no commit timestamp for transaction %s", xid)
	}

	return BatchMeasurement{
		Events:      stored,
		CommittedAt: committed.Time,
		Commit:      finishedAt.Sub(commitStartedAt),
		Transaction: finishedAt.Sub(startedAt),
	}, nil
}

// PublishedCount counts the rows that polling has marked delivered in the test schema.
func (c *Client) PublishedCount(ctx context.Context) (int, error) {
	var count int
	err := c.pool.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE published_at IS NOT NULL").Scan(&count)
	return count, err
}

// WALBytesSince reports WAL generated across the PostgreSQL instance since the watermark.
func (c *Client) WALBytesSince(ctx context.Context, watermark string) (int64, error) {
	var size int64
	err := c.pool.QueryRow(ctx, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::text::pg_lsn)::bigint",
		watermark).Scan(&size)
	return size, err
}

// RetainedWALBytes reports the distance from the slot restart position to the current WAL position.
func (c *Client) RetainedWALBytes(ctx context.Context) (int64, error) {
	var size int64
	err := c.pool.QueryRow(ctx, `SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), restart_lsn)::bigint
		FROM pg_replication_slots WHERE slot_name = $1`, c.schema).Scan(&size)
	return size, err
}
