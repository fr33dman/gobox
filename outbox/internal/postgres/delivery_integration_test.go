//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/outbox/internal/postgres/polling"
	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/fr33dman/gobox/outbox/internal/testpg"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestIntegrationSourcesResumeAfterFailedDelivery(t *testing.T) {
	t.Run("wrong schema", func(t *testing.T) {
		ctx := t.Context()
		pool := prepareReplication(t)
		start := slotPosition(ctx, t, pool)
		testpg.Exec(t, pool, insertFixture)

		reader := newTestReader(t, pool, "wrong_schema")
		readCtx, stop := context.WithTimeout(ctx, time.Second)
		defer stop()

		err := reader.Run(readCtx, func(context.Context, []outbox.Event) ([]relay.Receipt, error) {
			return nil, errors.New("unexpected delivery")
		})
		if err == nil || !strings.Contains(err.Error(), "wrong_schema") {
			t.Errorf("expected a schema mismatch, got %v", err)
		}
		if slotPosition(ctx, t, pool) != start {
			t.Fatal("misconfigured reader advanced the slot")
		}
	})

	t.Run("polling", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		pool := testpg.NewOutbox(t, "gobox_delivery_test")
		testpg.Exec(t, pool, insertFixture)

		poller := &polling.Poller{Pool: pool, Config: polling.Config{
			Schema: "gobox_delivery_test", Interval: 10 * time.Millisecond, BatchSize: 10,
		}}

		advanced := func() bool {
			var published bool
			err := pool.QueryRow(ctx, "SELECT count(*) = 2 FROM gobox_delivery_test.outbox WHERE published_at IS NOT NULL").Scan(&published)
			if err != nil {
				t.Fatal(err)
			}

			return published
		}

		checkFailedUpdate(ctx, t, pool, poller, advanced)
		checkRetry(ctx, t, poller, advanced)
		checkPublishedTimes(ctx, t, pool)
	})

	t.Run("replication", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		pool := prepareReplication(t)
		testpg.Exec(t, pool, insertFixture)
		committed := walPosition(ctx, t, pool)

		reader := newTestReader(t, pool, "gobox_delivery_test")
		advanced := func() bool { return slotPosition(ctx, t, pool) >= committed }

		checkFailedUpdate(ctx, t, pool, reader, advanced)
		checkRetry(ctx, t, reader, advanced)
		checkPublishedTimes(ctx, t, pool)
	})
}

func checkRetry(ctx context.Context, t *testing.T, source relay.Source, advanced func() bool) {
	t.Helper()

	want := expectedEvents()
	check := func(events []outbox.Event) error {
		for i := range events {
			events[i].CreatedAt = events[i].CreatedAt.UTC()
		}
		if !slices.Equal(events, want) {
			return fmt.Errorf("unexpected events: %#v", events)
		}
		return nil
	}

	failure := errors.New("broker unavailable")
	err := source.Run(ctx, func(_ context.Context, events []outbox.Event) ([]relay.Receipt, error) {
		if err := check(events); err != nil {
			return nil, err
		}
		return nil, failure
	})
	if !errors.Is(err, failure) || advanced() {
		t.Fatalf("expected failure without checkpoint, got %v", err)
	}

	runUntilCheckpoint(ctx, t, source, func(_ context.Context, events []outbox.Event) ([]relay.Receipt, error) {
		return testReceipts(events), check(events)
	}, advanced)
}

func runUntilCheckpoint(ctx context.Context, t *testing.T, source relay.Source, deliver relay.Deliver, advanced func() bool) {
	t.Helper()

	readCtx, stop := context.WithCancel(ctx)
	result := make(chan error, 1)
	go func() {
		result <- source.Run(readCtx, deliver)
		close(result)
	}()
	defer func() {
		stop()
		if err := <-result; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("shutdown = %v", err)
		}
	}()

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for !advanced() {
		select {
		case err := <-result:
			t.Fatalf("relay stopped before checkpoint: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
}

func checkFailedUpdate(ctx context.Context, t *testing.T, pool *pgxpool.Pool, source relay.Source, advanced func() bool) {
	t.Helper()

	const reject = "ALTER TABLE gobox_delivery_test.outbox ADD CONSTRAINT reject_ack CHECK (published_at IS NULL)"
	if _, err := pool.Exec(ctx, reject); err != nil {
		t.Fatal(err)
	}

	err := source.Run(ctx, func(_ context.Context, events []outbox.Event) ([]relay.Receipt, error) {
		return testReceipts(events), nil
	})
	if err == nil || !strings.Contains(err.Error(), "reject_ack") {
		t.Fatalf("expected update failure after ACK, got %v", err)
	}
	if advanced() {
		t.Fatal("failed update acknowledged the transaction")
	}

	if _, err := pool.Exec(ctx, "ALTER TABLE gobox_delivery_test.outbox DROP CONSTRAINT reject_ack"); err != nil {
		t.Fatal(err)
	}
}
