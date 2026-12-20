// Package relay defines the delivery contract between a committed outbox and a broker.
package relay

import (
	"context"
	"errors"

	"github.com/fr33dman/gobox/outbox"
)

type (
	// Deliver publishes a batch of committed events. A nil result means that the
	// broker has acknowledged every event in the batch.
	Deliver func(context.Context, []outbox.Event) error

	// Source reads committed events until cancellation or an error. It may persist
	// progress through a batch only after deliver returns nil. A batch can be
	// delivered again if the process stops before its progress is persisted.
	Source interface {
		Run(ctx context.Context, deliver Deliver) error
	}

	// Publisher sends events using their original IDs. Publish returns nil only
	// after the broker has acknowledged all events.
	Publisher interface {
		Publish(ctx context.Context, events []outbox.Event) error
	}

	// Relay holds the source and publisher for one delivery process.
	Relay struct {
		Source    Source
		Publisher Publisher
	}
)

// Run connects the source to the publisher until stopped or delivery fails.
func (r *Relay) Run(ctx context.Context) error {
	if r.Source == nil || r.Publisher == nil {
		return errors.New("relay requires a source and publisher")
	}
	return r.Source.Run(ctx, r.Publisher.Publish)
}
