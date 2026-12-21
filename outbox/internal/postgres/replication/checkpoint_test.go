package replication

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/jackc/pglogrepl"
)

func TestKeepaliveCheckpointOrder(t *testing.T) {
	t.Parallel()

	var writer checkpointWriter
	stream := replicationStream{decoder: newDecoder("public"), position: writer.position}
	output := make(chan walBatch, 8)
	keepalive := func(end pglogrepl.LSN) {
		t.Helper()
		msg := pglogrepl.PrimaryKeepaliveMessage{ServerWALEnd: end}
		if err := stream.keepalive(t.Context(), msg, output); err != nil {
			t.Fatal(err)
		}
	}

	keepalive(0)
	keepalive(10)
	if _, err := stream.decoder.apply(&pglogrepl.BeginMessage{}); err != nil {
		t.Fatal(err)
	}

	// No insert has arrived yet. This is still an open transaction.
	keepalive(15)
	commit, err := stream.decoder.apply(&pglogrepl.CommitMessage{TransactionEndLSN: 20})
	if err != nil {
		t.Fatal(err)
	}
	output <- commit
	keepalive(40)
	keepalive(30)
	close(output)

	var markers []pglogrepl.LSN
	for batch := range output {
		markers = append(markers, batch.Checkpoint)
	}
	if !slices.Equal(markers, []pglogrepl.LSN{10, 20, 40, 30}) || writer.position() != 0 {
		t.Fatalf("unexpected markers %v or premature feedback %v", markers, writer.position())
	}

	for _, marker := range markers {
		if err := writer.appendBatch(t.Context(), confirmation{Checkpoint: marker}); err != nil {
			t.Fatal(err)
		}
		if err := writer.flush(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if got := writer.position(); got != 40 {
		t.Fatalf("late marker moved LSN to %d, want 40", got)
	}
}

func TestFailedPublishStopsLaterKeepalive(t *testing.T) {
	t.Parallel()

	var writer checkpointWriter
	failure := errors.New("broker unavailable")
	pipeline := relay.Pipeline[pglogrepl.LSN]{
		Read: func(ctx context.Context, output chan<- walBatch) error {
			stream := replicationStream{position: writer.position, decoder: newDecoder("public")}
			for _, batch := range []walBatch{
				{Checkpoint: 10},
				{Checkpoint: 20, Events: []outbox.Event{{}}},
				{Checkpoint: 30},
			} {
				if err := stream.submit(ctx, output, batch); err != nil {
					return err
				}
			}

			return nil
		},
		Publish: func(context.Context, []outbox.Event) ([]relay.Receipt, error) { return nil, failure },
		Write:   writer.run,
	}

	if err := pipeline.Run(t.Context()); !errors.Is(err, failure) {
		t.Fatalf("expected publisher error, got %v", err)
	}
	if got := writer.position(); got != 10 {
		t.Fatalf("durable position = %d, want 10", got)
	}
}
