//go:build e2e

package scenario

import (
	"context"
	"testing"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/tests/internal/postgres"
)

// Checkpoint checks whether a given event has durable delivery progress.
type Checkpoint func(context.Context, outbox.Event) (bool, error)

const checkpointPollInterval = 20 * time.Millisecond

// AfterCommit captures the post-commit WAL position before checking Kafka.
func (env *Environment) AfterCommit(ctx context.Context, t *testing.T) Checkpoint {
	t.Helper()

	client := env.Postgres
	if env.Relay.Mode == Polling {
		return client.EventPublished
	}

	watermark, err := client.CurrentWALPosition(ctx)
	if err != nil {
		t.Fatalf("read post-commit WAL position: %v", err)
	}

	return func(ctx context.Context, event outbox.Event) (bool, error) {
		advanced, err := client.ReplicationReached(ctx, watermark)
		if err != nil || !advanced {
			return false, err
		}

		return client.EventPublished(ctx, event)
	}
}

// Wait waits for both the row and any replication checkpoint.
func (check Checkpoint) Wait(ctx context.Context, t *testing.T, event outbox.Event) {
	t.Helper()

	ticker := time.NewTicker(checkpointPollInterval)
	defer ticker.Stop()
	for {
		// Check immediately so a checkpoint already written by the relay incurs no wait.
		saved, err := check(ctx, event)
		if err != nil {
			t.Fatalf("read delivery checkpoint: %v (scenario: %v)", err, context.Cause(ctx))
		}
		if saved {
			return
		}

		// Wait for the next check or stop at the scenario deadline.
		select {
		case <-ctx.Done():
			t.Fatalf("checkpoint did not advance for event %s: %v", postgres.EventID(event), context.Cause(ctx))
		case <-ticker.C:
		}
	}
}
