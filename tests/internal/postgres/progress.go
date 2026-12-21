package postgres

import (
	"context"

	"github.com/fr33dman/gobox"
)

// OutboxExists reports whether the given event is present in the test schema.
func (c *Client) OutboxExists(ctx context.Context, event gobox.Event) (bool, error) {
	var exists bool
	err := c.pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM outbox WHERE id = $1)", EventID(event)).Scan(&exists)
	return exists, err
}

// EventPublished reports whether the relay saved delivery progress for this event.
func (c *Client) EventPublished(ctx context.Context, event gobox.Event) (bool, error) {
	var published bool
	err := c.pool.QueryRow(ctx, "SELECT published_at IS NOT NULL FROM outbox WHERE id = $1",
		EventID(event)).Scan(&published)
	return published, err
}

// CurrentWALPosition returns the current WAL insertion position.
func (c *Client) CurrentWALPosition(ctx context.Context) (string, error) {
	var lsn string
	err := c.pool.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&lsn)
	return lsn, err
}

// ReplicationReached checks whether the slot confirmed WAL through the watermark.
func (c *Client) ReplicationReached(ctx context.Context, watermark string) (bool, error) {
	var advanced bool
	err := c.pool.QueryRow(ctx, `SELECT confirmed_flush_lsn >= $2::text::pg_lsn
		FROM pg_replication_slots WHERE slot_name = $1`, c.schema, watermark).Scan(&advanced)
	return advanced, err
}
