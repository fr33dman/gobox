//go:build integration

package replication

import (
	"encoding/binary"
	"strings"
	"testing"
	"time"

	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/fr33dman/gobox/outbox/internal/testpg"
)

func TestIntegrationCheckpointDrainAndReplay(t *testing.T) {
	ctx := t.Context()
	pool := testpg.NewSchema(t, "gobox_checkpoint_test")
	testpg.Exec(t, pool, `CREATE TABLE gobox_checkpoint_test.outbox (id uuid PRIMARY KEY, published_at timestamptz);
		INSERT INTO gobox_checkpoint_test.outbox VALUES
			('10000000-0000-0000-0000-000000000000', NULL),
			('20000000-0000-0000-0000-000000000000', NULL)`)

	first := relay.Receipt{ID: [16]byte{0x10}, PublishedAt: time.Unix(100, 0)}
	second := relay.Receipt{ID: [16]byte{0x20}, PublishedAt: time.Unix(200, 0)}
	writer := checkpointWriter{pool: pool, schema: "gobox_checkpoint_test"}
	input := make(chan confirmation, 3)
	input <- confirmation{Receipts: []relay.Receipt{first}, Checkpoint: 10}
	input <- confirmation{Checkpoint: 20}
	input <- confirmation{Receipts: []relay.Receipt{second}, Checkpoint: 30}
	close(input)

	if err := writer.run(ctx, input); err != nil {
		t.Fatal(err)
	}
	if got := writer.position(); got != 30 {
		t.Fatalf("drained LSN = %d, want 30", got)
	}

	// A restart after SQL commit but before feedback may replay either transaction.
	replay := first
	replay.PublishedAt = time.Unix(300, 0)
	if err := writer.appendBatch(ctx, confirmation{Receipts: []relay.Receipt{replay}, Checkpoint: 40}); err != nil {
		t.Fatal(err)
	}
	if err := writer.flush(ctx); err != nil {
		t.Fatal(err)
	}
	var a, b time.Time
	err := pool.QueryRow(ctx, "SELECT min(published_at), max(published_at) FROM gobox_checkpoint_test.outbox").Scan(&a, &b)
	if err != nil || !a.Equal(first.PublishedAt) || !b.Equal(second.PublishedAt) {
		t.Fatalf("persisted ACK times = %v, %v: %v", a, b, err)
	}
}

// TestIntegrationSplitTransactionFailure leaves the last ID absent. The first
// UPDATE commits, but feedback must stop at the preceding transaction.
func TestIntegrationSplitTransactionFailure(t *testing.T) {
	ctx := t.Context()
	pool := testpg.NewSchema(t, "gobox_split_test")
	testpg.Exec(t, pool, `CREATE TABLE gobox_split_test.outbox (id uuid PRIMARY KEY, published_at timestamptz)`)

	receipts := make([]relay.Receipt, updateBatchSize+1)
	for i := range receipts {
		binary.BigEndian.PutUint64(receipts[i].ID[8:], uint64(i))
		receipts[i].PublishedAt = time.Unix(int64(i), 0)
	}

	testpg.Exec(t, pool, `INSERT INTO gobox_split_test.outbox (id)
        SELECT lpad(to_hex(i), 32, '0')::uuid FROM generate_series(0, $1::int) i`, updateBatchSize-1)

	writer := checkpointWriter{pool: pool, schema: "gobox_split_test"}
	input := make(chan confirmation, 3)
	input <- confirmation{Checkpoint: 10, Receipts: receipts[:1]}
	input <- confirmation{Checkpoint: 20, Receipts: receipts[1:]}
	input <- confirmation{Checkpoint: 30}
	close(input)

	if err := writer.run(ctx, input); err == nil || !strings.Contains(err.Error(), "incomplete delivery update") {
		t.Fatalf("want missing row error, got %v", err)
	}
	if got := writer.position(); got != 10 {
		t.Fatalf("partial transaction advanced feedback to %d", got)
	}

	var count int
	err := pool.QueryRow(ctx, "SELECT count(published_at) FROM gobox_split_test.outbox").Scan(&count)
	if err != nil || count != updateBatchSize {
		t.Fatalf("persisted %d rows, want %d, error %v", count, updateBatchSize, err)
	}
}
