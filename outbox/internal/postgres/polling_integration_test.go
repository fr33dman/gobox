//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/outbox/internal/postgres/polling"
	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/fr33dman/gobox/outbox/internal/testpg"
	"golang.org/x/sync/errgroup"
)

// Insert a second event during publication. An idle delay after a partial
// batch would make the second publish miss the deadline.
func TestIntegrationPollingDrainsPartialBatches(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	pool := testpg.NewOutbox(t, "gobox_delivery_test")
	insert := func(ctx context.Context, id, key string) error {
		_, err := pool.Exec(ctx, `INSERT INTO gobox_delivery_test.outbox
			(id, aggregate_type, aggregate_id, event_type, payload, headers, created_at)
			VALUES ($1, 'docs', $2, 'created', '{}', '{}', clock_timestamp())`, id, key)
		return err
	}
	if err := insert(ctx, "20000000-0000-0000-0000-000000000001", "first"); err != nil {
		t.Fatal(err)
	}

	poller := &polling.Poller{Pool: pool, Config: polling.Config{
		Schema: "gobox_delivery_test", Interval: time.Hour, BatchSize: 10,
	}}

	delivered := errors.New("both partial batches reached the publisher")
	err := poller.Run(ctx, func(ctx context.Context, events []outbox.Event) ([]relay.Receipt, error) {
		if len(events) != 1 {
			return nil, errors.New("expected a batch with one event")
		}
		switch events[0].AggregateId {
		case "first":
			return testReceipts(events), insert(ctx, "20000000-0000-0000-0000-000000000002", "second")
		case "second":
			return nil, delivered
		default:
			return nil, errors.New("unexpected event")
		}
	})
	if !errors.Is(err, delivered) {
		t.Fatalf("polling waited between partial batches: %v", err)
	}
}

// TestIntegrationPollingWorkersKeepLocks blocks both pollers before acknowledgement.
// Each transaction must keep exclusive access to its row.
func TestIntegrationPollingWorkersKeepLocks(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	pool := testpg.NewOutbox(t, "gobox_delivery_test")
	testpg.Exec(t, pool, insertFixture)

	poller := polling.Poller{Pool: pool, Config: polling.Config{
		Schema: "gobox_delivery_test", Interval: time.Hour, BatchSize: 1,
	}}

	ids := make(chan [16]byte, 2)
	release := make(chan struct{})
	publish := func(ctx context.Context, events []outbox.Event) ([]relay.Receipt, error) {
		ids <- events[0].Id
		select {
		case <-release:
			return testReceipts(events), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	group, workerCtx := errgroup.WithContext(ctx)
	for range 2 {
		group.Go(func() error { return poller.Run(workerCtx, publish) })
	}
	defer func() {
		cancel()
		if err := group.Wait(); err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("stop polling: %v", err)
		}
	}()

	var locked [2][16]byte
	for i := range locked {
		select {
		case locked[i] = <-ids:
		case <-workerCtx.Done():
			t.Fatal(context.Cause(workerCtx))
		}
	}
	if locked[0] == locked[1] {
		t.Fatal("pollers selected the same row")
	}
	close(release)

	for {
		var count int
		if err := pool.QueryRow(workerCtx, "SELECT count(published_at) FROM gobox_delivery_test.outbox").Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count == len(locked) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	checkPublishedTimes(ctx, t, pool)
}
