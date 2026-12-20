package postgres

import (
	"context"

	"github.com/fr33dman/gobox"
	"github.com/jackc/pgx/v5"
)

type transactionOutcome bool

const (
	// CommitTransaction makes the fixture visible to the relay.
	CommitTransaction transactionOutcome = true
	// RollbackTransaction discards all fixture writes.
	RollbackTransaction transactionOutcome = false
)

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

	if outcome == CommitTransaction {
		err = tx.Commit(ctx)
	} else {
		err = tx.Rollback(ctx)
	}
	if err != nil {
		return nil, err
	}

	return stored, nil
}

// insertEvents writes the events in order and returns their assigned IDs.
func insertEvents(ctx context.Context, tx pgx.Tx, events []gobox.Event) ([]gobox.Event, error) {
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
