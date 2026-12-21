package relay

import (
	"context"
	"errors"
	"fmt"

	"github.com/fr33dman/gobox/outbox"
)

var errInvalidReceipt = errors.New("invalid publication receipt")

func publish[T any](ctx context.Context, deliver Deliver, batches <-chan Batch[T],
	confirmations chan<- Confirmation[T], writerDone <-chan struct{},
) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case batch, ok := <-batches:
			if !ok {
				return nil
			}

			receipts, err := publishBatch(ctx, deliver, batch.Events)
			if err != nil {
				return fmt.Errorf("publish batch: %w", err)
			}

			// Even on cancellation an acknowledged batch belongs to the writer.
			select {
			case confirmations <- Confirmation[T]{Receipts: receipts, Checkpoint: batch.Checkpoint}:
			case <-writerDone:
				return context.Cause(ctx)
			}
		}
	}
}

func publishBatch(ctx context.Context, deliver Deliver, events []outbox.Event) ([]Receipt, error) {
	if len(events) == 0 {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	receipts, err := deliver(ctx, events)
	if err != nil {
		return nil, err
	}

	if len(receipts) != len(events) {
		return nil, fmt.Errorf("%w: got %d for %d events", errInvalidReceipt, len(receipts), len(events))
	}
	for i, receipt := range receipts {
		if receipt.ID != events[i].Id || receipt.PublishedAt.IsZero() {
			return nil, fmt.Errorf("%w for event %x at index %d", errInvalidReceipt, events[i].Id, i)
		}
	}

	return receipts, nil
}
