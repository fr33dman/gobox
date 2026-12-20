package polling

import (
	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/outbox/internal/postgres/sqlc"
)

func eventsFromRows(rows []sqlc.LockPendingEventsRow) []outbox.Event {
	events := make([]outbox.Event, len(rows))
	for i, row := range rows {
		events[i] = outbox.Event{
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

	return events
}
