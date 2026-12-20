package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/outbox/internal/postgres/polling"
	"github.com/fr33dman/gobox/outbox/internal/postgres/replication"
	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestSourcesResumeAfterFailedDelivery(t *testing.T) {
	dsn := os.Getenv("GOBOX_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set GOBOX_TEST_DATABASE_URL to a disposable database with logical decoding")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	start := prepareDeliveryFixture(ctx, t, pool)

	t.Run("wrong schema", func(t *testing.T) {
		reader := newTestReader(t, dsn, "wrong_schema")
		readCtx, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		err := reader.Run(readCtx, func(context.Context, []outbox.Event) error {
			return errors.New("unexpected delivery")
		})
		if err == nil || !strings.Contains(err.Error(), "wrong_schema") {
			t.Errorf("expected a schema mismatch, got %v", err)
		}
		if slotPosition(ctx, t, pool) != start {
			t.Fatal("misconfigured reader advanced the slot")
		}
	})

	t.Run("polling", func(t *testing.T) {
		poller := &polling.Poller{Pool: pool, Config: polling.Config{
			Schema: "gobox_delivery_test", Interval: 10 * time.Millisecond, BatchSize: 10,
		}}
		checkRetry(ctx, t, poller, func() bool {
			var published bool
			err := pool.QueryRow(ctx, "SELECT count(*) = 2 FROM gobox_delivery_test.outbox WHERE published_at IS NOT NULL").Scan(&published)
			if err != nil {
				t.Fatal(err)
			}
			return published
		})
	})
	t.Run("replication", func(t *testing.T) {
		reader := newTestReader(t, dsn, "gobox_delivery_test")
		checkRetry(ctx, t, reader, func() bool {
			return slotPosition(ctx, t, pool) > start
		})
	})
	t.Run("polling drains partial batches", func(t *testing.T) {
		checkPollingPartialBatches(ctx, t, pool)
	})
}

func prepareDeliveryFixture(ctx context.Context, t *testing.T, pool *pgxpool.Pool) pglogrepl.LSN {
	t.Helper()
	execSQL := func(query string) {
		t.Helper()
		if _, err := pool.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	execSQL(`CREATE SCHEMA gobox_delivery_test;
		CREATE TABLE gobox_delivery_test.outbox (
			id uuid PRIMARY KEY, aggregate_type text NOT NULL, aggregate_id text NOT NULL,
			event_type text NOT NULL, payload jsonb NOT NULL, headers jsonb NOT NULL,
			created_at timestamptz NOT NULL, dedup_key text, seq bigint, published_at timestamptz
		);
		CREATE PUBLICATION gobox_delivery_test FOR TABLE gobox_delivery_test.outbox WITH (publish = 'insert')`)
	cleanup := func(query string) {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(cleanupCtx, query); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(func() { cleanup("DROP PUBLICATION gobox_delivery_test; DROP SCHEMA gobox_delivery_test CASCADE") })
	execSQL("SELECT pg_create_logical_replication_slot('gobox_delivery_test', 'pgoutput')")
	t.Cleanup(func() { cleanup("SELECT pg_drop_replication_slot('gobox_delivery_test')") })
	start := slotPosition(ctx, t, pool)
	execSQL(`INSERT INTO gobox_delivery_test.outbox VALUES
		('10000000-0000-0000-0000-000000000001', 'docs', '1', 'created', '{"value": 1}', '{}', '2026-01-01T10:00:00Z', NULL, NULL),
		('10000000-0000-0000-0000-000000000002', 'docs', '1', 'updated', '{"value": 2}', '{}', '2026-01-01T10:00:01Z', 'unique', 2)`)

	return start
}

func slotPosition(ctx context.Context, t *testing.T, pool *pgxpool.Pool) pglogrepl.LSN {
	t.Helper()
	var pos pglogrepl.LSN
	err := pool.QueryRow(ctx, "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = 'gobox_delivery_test'").Scan(&pos)
	if err != nil {
		t.Fatal(err)
	}
	return pos
}

func newTestReader(t *testing.T, dsn, schema string) *replication.Reader {
	t.Helper()
	reader, err := replication.NewReader(dsn, replication.Config{
		Schema: schema, Slot: "gobox_delivery_test", Publication: "gobox_delivery_test",
	})
	if err != nil {
		t.Fatal(err)
	}
	return reader
}

func checkRetry(ctx context.Context, t *testing.T, source relay.Source, advanced func() bool) {
	t.Helper()
	want := []outbox.Event{
		{
			Id: [16]byte{0x10, 15: 1}, AggregateType: "docs", AggregateId: "1", EventType: "created",
			Payload: `{"value": 1}`, Headers: "{}", CreatedAt: time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC),
		},
		{
			Id: [16]byte{0x10, 15: 2}, AggregateType: "docs", AggregateId: "1", EventType: "updated",
			Payload: `{"value": 2}`, Headers: "{}", CreatedAt: time.Date(2026, 1, 1, 10, 0, 1, 0, time.UTC), DedupKey: "unique", Seq: 2,
		},
	}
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
	err := source.Run(ctx, func(_ context.Context, events []outbox.Event) error {
		if err := check(events); err != nil {
			return err
		}
		return failure
	})
	if !errors.Is(err, failure) || advanced() {
		t.Fatalf("expected failure without checkpoint, got %v", err)
	}

	readCtx, stop := context.WithCancel(ctx)
	defer stop()
	result := make(chan error, 1)
	go func() {
		result <- source.Run(readCtx, func(_ context.Context, events []outbox.Event) error {
			return check(events)
		})
	}()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !advanced() {
		select {
		case err := <-result:
			t.Fatalf("retry stopped before checkpoint: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
	stop()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Errorf("shutdown = %v", err)
	}
}

// checkPollingPartialBatches writes the second event while the first is being published.
func checkPollingPartialBatches(ctx context.Context, t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if _, err := pool.Exec(ctx, "UPDATE gobox_delivery_test.outbox SET published_at = clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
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
	err := poller.Run(ctx, func(ctx context.Context, events []outbox.Event) error {
		if len(events) != 1 {
			return errors.New("expected a batch with one event")
		}
		switch events[0].AggregateId {
		case "first":
			return insert(ctx, "20000000-0000-0000-0000-000000000002", "second")
		case "second":
			return delivered
		default:
			return errors.New("unexpected event")
		}
	})
	if !errors.Is(err, delivered) {
		t.Fatalf("polling waited between partial batches: %v", err)
	}
}
