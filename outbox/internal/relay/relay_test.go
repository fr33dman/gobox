package relay

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/fr33dman/gobox/outbox"
)

func TestPublisherRejectsInvalidReceipts(t *testing.T) {
	t.Parallel()

	first := Receipt{ID: [16]byte{1}, PublishedAt: time.Unix(1, 0)}
	second := Receipt{ID: [16]byte{2}, PublishedAt: time.Unix(2, 0)}
	events := []outbox.Event{{Id: first.ID}, {Id: second.ID}}

	for name, receipts := range map[string][]Receipt{
		"partial":           {first},
		"duplicate":         {first, first},
		"wrong order":       {second, first},
		"missing timestamp": {first, {ID: second.ID}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			deliver := func(context.Context, []outbox.Event) ([]Receipt, error) {
				return receipts, nil
			}
			if _, err := publishBatch(t.Context(), deliver, events); !errors.Is(err, errInvalidReceipt) {
				t.Fatalf("expected invalid receipt, got %v", err)
			}
		})
	}
}

func TestPipelineDrainsAcknowledgedBatchOnStop(t *testing.T) {
	t.Parallel()

	ctx, stop := context.WithCancel(t.Context())
	t.Cleanup(stop)

	var saved []int
	pipeline := Pipeline[int]{
		Read: func(ctx context.Context, output chan<- Batch[int]) error {
			output <- Batch[int]{Checkpoint: 1}
			output <- Batch[int]{Events: []outbox.Event{{}}, Checkpoint: 2}
			<-ctx.Done()

			return ctx.Err()
		},
		Publish: func(context.Context, []outbox.Event) ([]Receipt, error) {
			stop()
			return []Receipt{{PublishedAt: time.Now()}}, nil
		},
		Write: func(_ context.Context, input <-chan Confirmation[int]) error {
			for batch := range input {
				saved = append(saved, batch.Checkpoint)
			}

			return nil
		},
	}

	if err := pipeline.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	if !slices.Equal(saved, []int{1, 2}) {
		t.Fatalf("persisted checkpoints %v, want [1 2]", saved)
	}
}

func TestWriterFailureCancelsBlockedStages(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	t.Cleanup(cancel)

	secondPublish := make(chan struct{})
	failure := errors.New("checkpoint failed")
	pipeline := Pipeline[int]{
		Read: func(ctx context.Context, output chan<- Batch[int]) error {
			for i := 1; ; i++ {
				select {
				case output <- Batch[int]{Events: []outbox.Event{{Seq: i}}, Checkpoint: i}:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		},
		Publish: func(ctx context.Context, events []outbox.Event) ([]Receipt, error) {
			if events[0].Seq == 2 {
				close(secondPublish)
				<-ctx.Done()

				return nil, ctx.Err()
			}

			return []Receipt{{PublishedAt: time.Now()}}, nil
		},
		Write: func(ctx context.Context, input <-chan Confirmation[int]) error {
			<-input
			select {
			case <-secondPublish:
				return failure
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}

	if err := pipeline.Run(ctx); !errors.Is(err, failure) {
		t.Fatalf("expected writer error, got %v", err)
	}
}

// The reader can prepare the second batch while Kafka is busy. The publisher
// can send that batch while the writer is still committing the first one.
func TestPipelineOverlapsStagesInOrder(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	t.Cleanup(cancel)

	secondRead := make(chan struct{})
	secondPublish := make(chan struct{})
	var saved []int

	pipeline := Pipeline[int]{
		Read: func(ctx context.Context, output chan<- Batch[int]) error {
			output <- Batch[int]{Events: []outbox.Event{{Seq: 1}}, Checkpoint: 1}
			close(secondRead)

			select {
			case output <- Batch[int]{Events: []outbox.Event{{Seq: 2}}, Checkpoint: 2}:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		Publish: func(ctx context.Context, events []outbox.Event) ([]Receipt, error) {
			if events[0].Seq == 1 {
				select {
				case <-secondRead:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			} else {
				close(secondPublish)
			}

			return []Receipt{{PublishedAt: time.Now()}}, nil
		},
		Write: func(ctx context.Context, input <-chan Confirmation[int]) error {
			first := <-input
			select {
			case <-secondPublish:
				saved = append(saved, first.Checkpoint)
			case <-ctx.Done():
				return ctx.Err()
			}

			for batch := range input {
				saved = append(saved, batch.Checkpoint)
			}

			return nil
		},
	}

	if err := pipeline.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(saved, []int{1, 2}) {
		t.Fatalf("persisted checkpoints %v, want [1 2]", saved)
	}
}
