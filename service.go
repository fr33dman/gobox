package gobox

import (
	"context"
	"encoding/json"
	repo2 "github.com/fr33dman/gobox/repo"
	"github.com/jackc/pgx/v5/pgtype"
)

// Outbox persists domain events into the Postgres outbox table.
type Outbox struct {
	repo *repo2.Queries
}

// NewOutbox binds the service to any pgx-compatible query executor or transaction.
func NewOutbox(dbtx repo2.DBTX) *Outbox {
	return &Outbox{
		repo2.New(dbtx),
	}
}

// Produce stores an event row that Debezium can later publish to Kafka.
func (o *Outbox) Produce(ctx context.Context, ev Event) (createdEv Event, err error) {
	var (
		payload, headers json.RawMessage
		row              repo2.Outbox
	)
	// Payload and headers are stored as jsonb, so callers can pass plain Go values.
	payload, err = json.Marshal(ev.Payload)
	if err != nil {
		return Event{}, err
	}
	headers, err = json.Marshal(ev.Headers)
	if err != nil {
		return Event{}, err
	}
	newInsert := repo2.InsertNewMessageParams{
		AggregateType: ev.AggregateType,
		AggregateID:   ev.AggregateId,
		EventType:     ev.EventType,
		Payload:       payload,
		Headers:       headers,
		DedupKey:      pgtype.Text{String: ev.DedupKey, Valid: true},
		Seq:           pgtype.Int8{Int64: int64(ev.Seq), Valid: true},
	}
	row, err = o.repo.InsertNewMessage(ctx, newInsert)
	if err != nil {
		return Event{}, err
	}

	// The returned event reflects the exact row stored in Postgres, including defaults.
	createdEv = Event{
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

	return createdEv, nil
}
