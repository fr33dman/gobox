//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/outbox/internal/postgres/replication"
	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/fr33dman/gobox/outbox/internal/testpg"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgxpool"
)

const insertFixture = `INSERT INTO gobox_delivery_test.outbox
	(id, aggregate_type, aggregate_id, event_type, payload, headers, created_at, dedup_key, seq) VALUES
		('10000000-0000-0000-0000-000000000001', 'docs', '1', 'created', '{"value": 1}', '{}', '2026-01-01T10:00:00Z', NULL, NULL),
		('10000000-0000-0000-0000-000000000002', 'docs', '1', 'updated', '{"value": 2}', '{}', '2026-01-01T10:00:01Z', 'unique', 2)`

func prepareReplication(t *testing.T) *pgxpool.Pool {
	t.Helper()

	pool := testpg.NewOutbox(t, "gobox_delivery_test")
	testpg.Exec(t, pool, "CREATE TABLE gobox_delivery_test.other (n int)")

	testpg.Exec(t, pool, `CREATE PUBLICATION gobox_delivery_test FOR TABLE gobox_delivery_test.outbox WITH (publish = 'insert')`)
	testpg.Cleanup(t, pool, "DROP PUBLICATION gobox_delivery_test")

	testpg.Exec(t, pool, "SELECT pg_create_logical_replication_slot('gobox_delivery_test', 'pgoutput')")
	testpg.Cleanup(t, pool, "SELECT pg_drop_replication_slot('gobox_delivery_test')")

	return pool
}

func walPosition(ctx context.Context, t *testing.T, pool *pgxpool.Pool) pglogrepl.LSN {
	t.Helper()

	var pos pglogrepl.LSN
	if err := pool.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&pos); err != nil {
		t.Fatal(err)
	}

	return pos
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

func newTestReader(t *testing.T, pool *pgxpool.Pool, schema string) *replication.Reader {
	t.Helper()

	reader, err := replication.NewReader(pool, replication.Config{
		Schema:      schema,
		Slot:        "gobox_delivery_test",
		Publication: "gobox_delivery_test",
	})
	if err != nil {
		t.Fatal(err)
	}

	return reader
}

// Give consecutive events distinct ACK times that cannot be confused with the SQL clock.
func testReceipts(events []outbox.Event) []relay.Receipt {
	receipts := make([]relay.Receipt, len(events))
	for i, event := range events {
		receipts[i] = relay.Receipt{ID: event.Id, PublishedAt: event.CreatedAt.Add(5 * time.Second)}
	}

	return receipts
}

func checkPublishedTimes(ctx context.Context, t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	var matched int
	err := pool.QueryRow(ctx, `SELECT count(*) FROM gobox_delivery_test.outbox
		WHERE published_at = created_at + interval '5 seconds'`).Scan(&matched)
	if err != nil || matched != 2 {
		t.Fatalf("rows with correct ACK time = %d, want 2: %v", matched, err)
	}
}

func expectedEvents() []outbox.Event {
	return []outbox.Event{
		{
			Id:            [16]byte{0x10, 15: 1},
			AggregateType: "docs",
			AggregateId:   "1",
			EventType:     "created",
			Payload:       `{"value": 1}`,
			Headers:       "{}",
			CreatedAt:     time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC),
		},
		{
			Id:            [16]byte{0x10, 15: 2},
			AggregateType: "docs",
			AggregateId:   "1",
			EventType:     "updated",
			Payload:       `{"value": 2}`,
			Headers:       "{}",
			CreatedAt:     time.Date(2026, 1, 1, 10, 0, 1, 0, time.UTC),
			DedupKey:      "unique",
			Seq:           2,
		},
	}
}
