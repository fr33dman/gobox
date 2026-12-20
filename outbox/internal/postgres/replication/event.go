package replication

import (
	"errors"
	"fmt"

	"github.com/fr33dman/gobox/outbox"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"
)

var errOutboxInsert = errors.New("invalid outbox insert")

func decodeOutboxInsert(types *pgtype.Map, relation *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData) (outbox.Event, error) {
	if tuple == nil || len(tuple.Columns) != len(relation.Columns) {
		return outbox.Event{}, fmt.Errorf("%w: tuple does not match relation metadata", errOutboxInsert)
	}

	var (
		event outbox.Event
		id    pgtype.UUID
		dedup pgtype.Text
		seq   pgtype.Int8
	)

	required := map[string]any{
		"id":             &id,
		"aggregate_type": &event.AggregateType,
		"aggregate_id":   &event.AggregateId,
		"event_type":     &event.EventType,
		"payload":        &event.Payload,
		"headers":        &event.Headers,
		"created_at":     &event.CreatedAt,
	}

	for i, column := range relation.Columns {
		name := column.Name
		dest, requiredColumn := required[name]
		switch name {
		case "dedup_key":
			dest = &dedup
		case "seq":
			dest = &seq
		}
		if dest == nil {
			continue
		}

		value := tuple.Columns[i]
		if value.DataType == pglogrepl.TupleDataTypeNull && !requiredColumn {
			continue
		}
		if value.DataType != pglogrepl.TupleDataTypeText {
			return event, fmt.Errorf("%w: expected text in column %s", errOutboxInsert, name)
		}

		if err := types.Scan(column.DataType, pgtype.TextFormatCode, value.Data, dest); err != nil {
			return event, fmt.Errorf("decode outbox column %s: %w", name, err)
		}
		delete(required, name)
	}

	if len(required) > 0 {
		return event, fmt.Errorf("%w: publication omits required columns", errOutboxInsert)
	}

	event.Id = id.Bytes
	event.DedupKey = dedup.String
	event.Seq = int(seq.Int64)

	return event, nil
}
