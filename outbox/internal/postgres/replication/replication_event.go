package replication

import (
	"fmt"

	"github.com/fr33dman/gobox/outbox"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"
)

func decodeOutboxInsert(types *pgtype.Map, relation *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData) (outbox.Event, error) {
	var event outbox.Event
	var id pgtype.UUID
	var dedup pgtype.Text
	var seq pgtype.Int8
	required := map[string]any{
		"id": &id, "aggregate_type": &event.AggregateType, "aggregate_id": &event.AggregateId,
		"event_type": &event.EventType, "payload": &event.Payload,
		"headers": &event.Headers, "created_at": &event.CreatedAt,
	}
	if tuple == nil || len(tuple.Columns) != len(relation.Columns) {
		return event, fmt.Errorf("outbox insert does not match relation metadata")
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
			return event, fmt.Errorf("expected text in outbox column %s", name)
		}
		if err := types.Scan(column.DataType, pgtype.TextFormatCode, value.Data, dest); err != nil {
			return event, fmt.Errorf("decode outbox column %s: %w", name, err)
		}
		delete(required, name)
	}
	if len(required) > 0 {
		return event, fmt.Errorf("outbox publication omits required columns")
	}
	event.Id = id.Bytes
	event.DedupKey = dedup.String
	event.Seq = int(seq.Int64)
	return event, nil
}
