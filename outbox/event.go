package outbox

import (
	"time"
)

// Event is the library-level representation of a single outbox record.
type Event struct {
	Id            [16]byte //nolint:revive // Preserve the public field name.
	AggregateType string
	AggregateId   string //nolint:revive // Preserve the public field name.
	EventType     string
	Payload       string
	Headers       string
	CreatedAt     time.Time
	DedupKey      string
	Seq           int
}
