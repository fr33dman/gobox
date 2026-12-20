package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/fr33dman/gobox/outbox/internal/postgres/sqlc"
	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/jackc/pgx/v5/pgtype"
)

var (
	errMissingACK       = errors.New("missing Kafka acknowledgement time")
	errIncompleteUpdate = errors.New("incomplete delivery update")
)

// MarkPublished preserves the first persisted ACK on replay. A missing row
// must fail the transaction before the source can advance its checkpoint.
func MarkPublished(ctx context.Context, q *sqlc.Queries, receipts []relay.Receipt) error {
	params := sqlc.MarkEventsPublishedParams{
		EventIds: make([]pgtype.UUID, len(receipts)),
		AckTimes: make([]pgtype.Timestamptz, len(receipts)),
	}

	for i, receipt := range receipts {
		if receipt.PublishedAt.IsZero() {
			return fmt.Errorf("%w for %x", errMissingACK, receipt.ID)
		}
		params.EventIds[i] = pgtype.UUID{Bytes: receipt.ID, Valid: true}
		params.AckTimes[i] = pgtype.Timestamptz{Time: receipt.PublishedAt, Valid: true}
	}

	n, err := q.MarkEventsPublished(ctx, params)
	if err != nil {
		return fmt.Errorf("mark batch published: %w", err)
	}
	if n != int64(len(receipts)) {
		return fmt.Errorf("%w: marked %d of %d outbox rows published", errIncompleteUpdate, n, len(receipts))
	}

	return nil
}
