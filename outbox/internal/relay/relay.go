// Package relay connects a source, an ordered publisher and a checkpoint writer.
package relay

import (
	"context"
	"errors"
	"time"

	"github.com/fr33dman/gobox/outbox"
)

type (
	// Receipt records when the publisher observed Kafka's acknowledgement.
	Receipt struct {
		ID          [16]byte
		PublishedAt time.Time
	}

	// Deliver returns one acknowledgement per event, in input order.
	Deliver func(context.Context, []outbox.Event) ([]Receipt, error)

	// Source binds a database session to the delivery pipeline for one run.
	Source interface {
		Run(context.Context, Deliver) error
	}

	// Batch transfers ownership of committed events and their source checkpoint.
	// An empty batch is an ordered progress marker and bypasses the broker.
	Batch[T any] struct {
		Events     []outbox.Event
		Checkpoint T
	}

	// Confirmation carries only acknowledged rows and their original checkpoint.
	Confirmation[T any] struct {
		Receipts   []Receipt
		Checkpoint T
	}

	// Pipeline keeps the source's checkpoint type opaque to the publisher.
	// Write consumes confirmations until its input closes, including during shutdown.
	Pipeline[T any] struct {
		Read    func(context.Context, chan<- Batch[T]) error
		Publish Deliver
		Write   func(context.Context, <-chan Confirmation[T]) error
	}
)

var errIncompletePipeline = errors.New("relay requires a reader, publisher and checkpoint writer")

// Run joins every stage before the source can release its database connection.
func (p Pipeline[T]) Run(ctx context.Context) error {
	if p.Read == nil || p.Publish == nil || p.Write == nil {
		return errIncompletePipeline
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	// A rendezvous at each boundary bounds read ahead to one batch per stage.
	batches := make(chan Batch[T])
	confirmations := make(chan Confirmation[T])
	writerDone := make(chan struct{})
	publisherDone := make(chan struct{})

	var writeErr error
	go func() {
		defer close(writerDone)
		writeErr = p.Write(ctx, confirmations)
		if writeErr != nil {
			cancel(writeErr)
		}
	}()

	go func() {
		defer close(publisherDone)
		defer close(confirmations)
		if err := publish(ctx, p.Publish, batches, confirmations, writerDone); err != nil {
			cancel(err)
		}
	}()

	if err := p.Read(ctx, batches); err != nil {
		cancel(err)
	}
	close(batches)

	<-publisherDone
	<-writerDone

	// A failed final flush must remain visible even during a requested stop.
	if writeErr != nil {
		return writeErr
	}

	return context.Cause(ctx)
}
