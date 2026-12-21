package replication

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/fr33dman/gobox/outbox/internal/postgres"
	"github.com/fr33dman/gobox/outbox/internal/postgres/sqlc"
	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgxpool"
)

type (
	confirmation = relay.Confirmation[pglogrepl.LSN]

	checkpointWriter struct {
		pool      *pgxpool.Pool
		schema    string
		confirmed atomic.Uint64

		// Only the writer goroutine touches the pending rows and their watermark.
		rows []relay.Receipt
		end  pglogrepl.LSN
	}
)

const (
	updateBatchSize = 500
	updateInterval  = 100 * time.Millisecond
	updateTimeout   = 5 * time.Second
)

func (w *checkpointWriter) position() pglogrepl.LSN {
	return pglogrepl.LSN(w.confirmed.Load())
}

// run drains every accepted confirmation before the reader sends final feedback.
func (w *checkpointWriter) run(ctx context.Context, input <-chan confirmation) error {
	ticker := time.NewTicker(updateInterval)
	defer ticker.Stop()

	w.rows = make([]relay.Receipt, 0, updateBatchSize)
	for {
		select {
		case batch, ok := <-input:
			if !ok {
				return w.flush(ctx)
			}
			if err := w.appendBatch(ctx, batch); err != nil {
				return err
			}
		case <-ticker.C:
			if err := w.flush(ctx); err != nil {
				return err
			}
		}
	}
}

func (w *checkpointWriter) appendBatch(ctx context.Context, batch confirmation) error {
	// A transaction can span several UPDATEs. Its LSN belongs exclusively
	// to the final chunk. Earlier chunks can commit only earlier markers.
	for len(batch.Receipts) > 0 {
		n := min(updateBatchSize-len(w.rows), len(batch.Receipts))
		w.rows = append(w.rows, batch.Receipts[:n]...)
		batch.Receipts = batch.Receipts[n:]

		if len(batch.Receipts) > 0 {
			if err := w.flush(ctx); err != nil {
				return err
			}
		}
	}

	// A keepalive has no receipts and follows all preceding rows in this queue.
	w.end = max(w.end, batch.Checkpoint)
	if len(w.rows) == updateBatchSize {
		return w.flush(ctx)
	}

	return nil
}

func (w *checkpointWriter) flush(ctx context.Context) error {
	if len(w.rows) > 0 {
		// An ACK already accepted by the writer can outlive reader cancellation.
		writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), updateTimeout)
		defer cancel()

		err := postgres.WithSchema(writeCtx, w.pool, w.schema, func(q *sqlc.Queries) error {
			return postgres.MarkPublished(writeCtx, q, w.rows)
		})
		if err != nil {
			return fmt.Errorf("persist replication checkpoint: %w", err)
		}

		w.rows = w.rows[:0]
	}

	if w.end > w.position() {
		w.confirmed.Store(uint64(w.end))
	}
	w.end = 0

	return nil
}
