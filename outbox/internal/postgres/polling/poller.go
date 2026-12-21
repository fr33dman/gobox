// Package polling locks pending outbox rows until their acknowledgements are stored.
package polling

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/fr33dman/gobox/outbox/internal/postgres"
	"github.com/fr33dman/gobox/outbox/internal/postgres/sqlc"
	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/jackc/pgx/v5/pgxpool"
)

type (
	// Config sets the schema, idle delay and maximum selection size.
	Config struct {
		Schema    string
		Interval  time.Duration
		BatchSize int
	}

	// Poller owns one independent sequence of locking transactions per Run.
	Poller struct {
		Pool   *pgxpool.Pool
		Config Config
	}

	session struct {
		pool     *pgxpool.Pool
		schema   string
		interval time.Duration
		limit    int32
		updated  chan error
	}
)

var errInvalidConfig = errors.New("polling requires a pool, schema, positive interval and batch size between 1 and 2147483647")

// Run connects the locking reader and transactional writer to a dedicated publisher.
func (p *Poller) Run(ctx context.Context, publish relay.Deliver) error {
	cfg := p.Config
	if p.Pool == nil || cfg.Schema == "" || cfg.Interval <= 0 || cfg.BatchSize <= 0 || cfg.BatchSize > math.MaxInt32 {
		return errInvalidConfig
	}

	s := session{
		pool:     p.Pool,
		schema:   cfg.Schema,
		interval: cfg.Interval,
		limit:    int32(cfg.BatchSize),
		updated:  make(chan error),
	}
	pipeline := relay.Pipeline[*sqlc.Queries]{Read: s.read, Publish: publish, Write: s.write}

	return pipeline.Run(ctx)
}

func (s *session) read(ctx context.Context, batches chan<- relay.Batch[*sqlc.Queries]) error {
	for ctx.Err() == nil {
		found, err := s.lockBatch(ctx, batches)
		if err != nil {
			return fmt.Errorf("deliver pending outbox batch: %w", err)
		}

		// Rows may arrive while Kafka acknowledges even a partially filled batch.
		if found {
			continue
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(s.interval):
		}
	}

	return ctx.Err()
}

func (s *session) lockBatch(ctx context.Context, batches chan<- relay.Batch[*sqlc.Queries]) (bool, error) {
	var found bool
	err := postgres.WithSchema(ctx, s.pool, s.schema, func(q *sqlc.Queries) error {
		rows, err := q.LockPendingEvents(ctx, s.limit)
		if err != nil {
			return fmt.Errorf("lock pending events: %w", err)
		}
		if len(rows) == 0 {
			return nil
		}

		found = true
		select {
		case batches <- relay.Batch[*sqlc.Queries]{Events: eventsFromRows(rows), Checkpoint: q}:
		case <-ctx.Done():
			return ctx.Err()
		}

		// The writer now owns q. Never roll back concurrently with its UPDATE,
		// even if the process is stopping. A failed publish closes updated.
		err, ok := <-s.updated
		if !ok {
			return context.Cause(ctx)
		}

		return err
	})

	return found, err
}

// A locked batch must be updated in its original transaction. The reader
// commits only after the writer returns ownership of the connection.
func (s *session) write(ctx context.Context, confirmed <-chan relay.Confirmation[*sqlc.Queries]) error {
	defer close(s.updated)

	for batch := range confirmed {
		err := postgres.MarkPublished(ctx, batch.Checkpoint, batch.Receipts)
		s.updated <- err
	}

	return nil
}
