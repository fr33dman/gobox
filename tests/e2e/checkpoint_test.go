//go:build e2e

package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/tests/internal/postgres"
)

const checkpointPollInterval = 20 * time.Millisecond

type checkpointCheck func(context.Context, outbox.Event) (bool, error)

// deliveryCheckpoint builds a progress check for the selected mode.
// In replication mode it records the WAL position before the fixture is committed.
func deliveryCheckpoint(ctx context.Context, t *testing.T, client *postgres.Client, mode string) checkpointCheck {
	t.Helper()

	// Polling acknowledges each event by setting published_at on its outbox row.
	if mode == pollingMode {
		return client.EventPublished
	}

	// Capture a WAL watermark after the rollback and before the committed write.
	watermark, err := client.CurrentWALPosition(ctx)
	requireOK(t, err)

	// Every event in the batch shares the slot's progress.
	return func(ctx context.Context, _ outbox.Event) (bool, error) {
		return client.ReplicationAdvancedPast(ctx, watermark)
	}
}

// waitForCheckpoint waits for the relay to persist delivery progress before the scenario deadline.
func waitForCheckpoint(ctx context.Context, t *testing.T, event outbox.Event, check checkpointCheck) {
	t.Helper()

	// Space out checkpoint queries while the relay finishes acknowledging the batch.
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
