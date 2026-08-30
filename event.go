package gobox

import (
	"time"
	"uuid"
)

// Event is the library-level representation of a single outbox record.
type Event struct {
	Id            uuid.UUID
	AggregateType string
	AggregateId   string
	EventType     string
	Payload       string
	Headers       string
	CreatedAt     time.Time
	DedupKey      string
	Seq           int
}
