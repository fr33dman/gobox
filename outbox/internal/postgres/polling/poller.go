// Package polling delivers pending outbox rows in locked batches.
package polling

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/outbox/internal/postgres/sqlc"
	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type (
	// Config sets the schema, idle delay and maximum selection size.
	Config struct {
		Schema    string
		Interval  time.Duration
		BatchSize int
	}
	// Poller holds row locks until delivery succeeds or the transaction rolls back.
	Poller struct {
		Pool   *pgxpool.Pool
		Config Config
	}
)

var _ relay.Source = (*Poller)(nil)

// Run delivers pending batches and waits after an empty selection.
func (p *Poller) Run(ctx context.Context, publish relay.Deliver) error {
	cfg := p.Config
	if p.Pool == nil || cfg.Schema == "" || cfg.Interval <= 0 || cfg.BatchSize <= 0 || cfg.BatchSize > math.MaxInt32 {
		return fmt.Errorf("polling requires a pool, schema, positive interval and batch size between 1 and 2147483647")
	}
	searchPath := "pg_catalog, " + pgx.Identifier{cfg.Schema}.Sanitize() + ", pg_temp"
	for {
		delivered, err := p.deliverPendingBatch(ctx, searchPath, publish)
		if err != nil {
			return err
		}
		// Rows may arrive while Kafka acknowledges the previous batch.
		if delivered {
			continue
		}
		timer := time.NewTimer(cfg.Interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// deliverPendingBatch keeps the selected rows locked until publication and the delivery update finish.
func (p *Poller) deliverPendingBatch(ctx context.Context, searchPath string, publish relay.Deliver) (bool, error) {
	var delivered bool
	err := pgx.BeginFunc(ctx, p.Pool, func(tx pgx.Tx) error {
		queries := sqlc.New(tx)
		batch, err := p.lockPendingBatch(ctx, queries, searchPath)
		if err != nil || len(batch.events) == 0 {
			return err
		}

		// Record delivery only after Kafka acknowledges every event in the batch.
		if err := publish(ctx, batch.events); err != nil {
			return fmt.Errorf("publish batch: %w", err)
		}
		if err := queries.MarkEventsPublished(ctx, batch.ids); err != nil {
			return fmt.Errorf("mark batch published: %w", err)
		}
		delivered = true
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("deliver pending outbox batch: %w", err)
	}
	return delivered, nil
}

type pendingBatch struct {
	events []outbox.Event
	ids    []pgtype.UUID
}

// lockPendingBatch selects outbox rows for this transaction and prepares them for publication.
func (p *Poller) lockPendingBatch(ctx context.Context, queries *sqlc.Queries, searchPath string) (pendingBatch, error) {
	if err := queries.SetOutboxSearchPath(ctx, searchPath); err != nil {
		return pendingBatch{}, fmt.Errorf("set outbox search path: %w", err)
	}
	rows, err := queries.LockPendingEvents(ctx, int32(p.Config.BatchSize))
	if err != nil {
		return pendingBatch{}, fmt.Errorf("lock pending events: %w", err)
	}
	if len(rows) == 0 {
		return pendingBatch{}, nil
	}

	batch := pendingBatch{
		events: make([]outbox.Event, len(rows)),
		ids:    make([]pgtype.UUID, len(rows)),
	}
	for i, row := range rows {
		batch.ids[i] = row.ID
		batch.events[i] = outbox.Event{
			Id:            row.ID.Bytes,
			AggregateType: row.AggregateType,
			AggregateId:   row.AggregateID,
			EventType:     row.EventType,
			Payload:       string(row.Payload),
			Headers:       string(row.Headers),
			CreatedAt:     row.CreatedAt.Time,
			DedupKey:      row.DedupKey.String,
			Seq:           int(row.Seq.Int64),
		}
	}
	return batch, nil
}
