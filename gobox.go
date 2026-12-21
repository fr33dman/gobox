// Package gobox exposes the transactional outbox API at the module root.
package gobox

import (
	"context"
	"database/sql"

	"github.com/fr33dman/gobox/outbox"
)

type (
	// Event represents a single outbox record.
	Event = outbox.Event
	// Configuration controls outbox migrations.
	Configuration = outbox.Configuration
	// OutboxConfiguration preserves the original migration API.
	OutboxConfiguration = outbox.Configuration
	// Outbox writes events through a PostgreSQL connection or transaction.
	Outbox = outbox.Outbox
)

// NewOutbox binds the writer to a pgx executor, typically the domain transaction.
func NewOutbox(dbtx outbox.DBTX) *Outbox {
	return outbox.NewOutbox(dbtx)
}

// MigrateOutboxTable applies the embedded PostgreSQL migrations.
// Use a direct connection or session pooling for the migration advisory lock.
func MigrateOutboxTable(ctx context.Context, db *sql.DB, cfg Configuration) error {
	return outbox.MigrateOutboxTable(ctx, db, cfg)
}
