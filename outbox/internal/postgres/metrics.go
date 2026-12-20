package postgres

import (
	"context"

	"github.com/fr33dman/gobox/outbox/internal/postgres/sqlc"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Metrics contains queue depth and optional replication distances from one scrape.
type Metrics struct {
	Pending       int64
	OldestSeconds float64
	LagBytes      float64
	RetainedBytes float64
}

// ReadMetrics reads the queue and optional slot in a schema-scoped transaction.
func ReadMetrics(ctx context.Context, pool *pgxpool.Pool, schema, slot string) (Metrics, error) {
	var stats Metrics
	err := WithSchema(ctx, pool, schema, func(q *sqlc.Queries) error {
		backlog, err := q.OutboxBacklog(ctx)
		if err != nil {
			return err
		}
		stats.Pending = backlog.Pending
		stats.OldestSeconds = backlog.OldestSeconds

		if slot == "" {
			return nil
		}

		lag, err := q.ReplicationLag(ctx, slot)
		if err != nil {
			return err
		}
		stats.LagBytes = lag.LagBytes
		stats.RetainedBytes = lag.RetainedBytes

		return nil
	})
	if err != nil {
		return Metrics{}, err
	}

	return stats, nil
}
