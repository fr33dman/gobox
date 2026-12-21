//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The insert precedes the keepalive, but its COMMIT follows a reader restart.
func TestIntegrationReplicationKeepaliveAcrossRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	pool := prepareReplication(t)
	reader := newTestReader(t, pool, "gobox_delivery_test")

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, insertFixture); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO gobox_delivery_test.other VALUES (1)"); err != nil {
		t.Fatal(err)
	}

	unrelated := walPosition(ctx, t, pool)
	runUntilCheckpoint(ctx, t, reader, func(context.Context, []outbox.Event) ([]relay.Receipt, error) {
		return nil, errors.New("delivered an uncommitted event")
	}, func() bool {
		return slotPosition(ctx, t, pool) >= unrelated
	})

	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	committed := walPosition(ctx, t, pool)
	checkRetry(ctx, t, reader, func() bool {
		return slotPosition(ctx, t, pool) >= committed
	})
	checkPublishedTimes(ctx, t, pool)
}

func TestIntegrationKeepaliveWaitsForBlockedUpdate(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	pool := prepareReplication(t)
	reader := newTestReader(t, pool, "gobox_delivery_test")

	if _, err := pool.Exec(ctx, insertFixture); err != nil {
		t.Fatal(err)
	}

	committed := walPosition(ctx, t, pool)

	lock, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lock.Rollback(ctx) }()

	if _, err := lock.Exec(ctx, "SELECT id FROM gobox_delivery_test.outbox FOR UPDATE"); err != nil {
		t.Fatal(err)
	}

	// Generate filtered WAL after the delivery transaction. Wait for the
	// sender to reach it and observe a feedback cycle while the UPDATE waits.
	if _, err := pool.Exec(ctx, "INSERT INTO gobox_delivery_test.other VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	target := walPosition(ctx, t, pool)

	var firstReply time.Time
	released := false
	runUntilCheckpoint(ctx, t, reader, func(_ context.Context, events []outbox.Event) ([]relay.Receipt, error) {
		return testReceipts(events), nil
	}, func() bool {
		if released {
			return slotPosition(ctx, t, pool) >= target
		}
		reply := feedbackWhileBlocked(ctx, t, pool, target, lock.Conn().PgConn().PID())
		if !reply.After(firstReply) {
			return false
		}
		if firstReply.IsZero() {
			firstReply = reply
			return false
		}
		if slotPosition(ctx, t, pool) >= committed {
			t.Fatal("feedback acknowledged a blocked delivery update")
		}
		if err := lock.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		released = true

		return false
	})
	checkPublishedTimes(ctx, t, pool)
}

// feedbackWhileBlocked returns zero until the sender has caught up and the
// delivery writer is waiting on the transaction that holds the row locks.
func feedbackWhileBlocked(ctx context.Context, t *testing.T, pool *pgxpool.Pool, target pglogrepl.LSN, blocker uint32) time.Time {
	t.Helper()

	var reply time.Time
	err := pool.QueryRow(ctx, `SELECT r.reply_time
		FROM pg_stat_replication r JOIN pg_replication_slots s ON s.active_pid = r.pid
		WHERE s.slot_name = 'gobox_delivery_test' AND r.sent_lsn >= $1::text::pg_lsn
		  AND r.reply_time IS NOT NULL
		  AND EXISTS (SELECT FROM pg_stat_activity WHERE $2 = ANY(pg_blocking_pids(pid)))`,
		target.String(), blocker).Scan(&reply)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal(err)
	}

	return reply
}
