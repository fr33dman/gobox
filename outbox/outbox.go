package outbox

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/fr33dman/gobox/outbox/internal/postgres/sqlc"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

type (
	// DBTX is the pgx-compatible executor used by the outbox writer.
	DBTX interface {
		Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
		Query(context.Context, string, ...any) (pgx.Rows, error)
		QueryRow(context.Context, string, ...any) pgx.Row
	}

	// Outbox persists domain events into the Postgres outbox table.
	Outbox struct {
		repo *sqlc.Queries
	}
)

// NewOutbox binds the service to any pgx-compatible query executor or transaction.
func NewOutbox(dbtx DBTX) *Outbox {
	return &Outbox{repo: sqlc.New(dbtx)}
}

// Produce stores an event row for later delivery.
func (o *Outbox) Produce(ctx context.Context, ev Event) (Event, error) {
	// Payload and headers are stored as jsonb, as JSON strings for compatibility with the existing writer.
	payload, err := json.Marshal(ev.Payload)
	if err != nil {
		return Event{}, fmt.Errorf("marshal event payload: %w", err)
	}
	headers, err := json.Marshal(ev.Headers)
	if err != nil {
		return Event{}, fmt.Errorf("marshal event headers: %w", err)
	}

	newInsert := sqlc.InsertNewMessageParams{
		AggregateType: ev.AggregateType,
		AggregateID:   ev.AggregateId,
		EventType:     ev.EventType,
		Payload:       payload,
		Headers:       headers,
		DedupKey:      pgtype.Text{String: ev.DedupKey, Valid: ev.DedupKey != ""},
		Seq:           pgtype.Int8{Int64: int64(ev.Seq), Valid: true},
	}

	row, err := o.repo.InsertNewMessage(ctx, newInsert)
	if err != nil {
		return Event{}, err
	}

	return eventFromRow(row), nil
}

// PostgreSQL supplies the ID, creation time and the persisted JSON representation.
func eventFromRow(row sqlc.Outbox) Event {
	return Event{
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
