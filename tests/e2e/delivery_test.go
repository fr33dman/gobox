//go:build e2e

package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/fr33dman/gobox/tests/e2e/internal/fixture"
	"github.com/fr33dman/gobox/tests/e2e/internal/scenario"
	"github.com/fr33dman/gobox/tests/internal/postgres"
)

const scenarioTimeout = 30 * time.Second

func TestPollingRelay(t *testing.T) {
	testDelivery(t, scenario.Polling)
}

func TestReplicationRelay(t *testing.T) {
	testDelivery(t, scenario.Replication)
}

func testDelivery(t *testing.T, mode string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), scenarioTimeout)
	defer cancel()

	events := fixture.Load(t)
	env := scenario.Prepare(ctx, t, "gobox_e2e_"+mode, mode, events)
	ctx = env.Start(ctx, t)

	checkRollback(ctx, t, env.Postgres, events)

	stored, err := env.Postgres.WriteEvents(ctx, events, postgres.CommitTransaction)
	requireOK(t, err)

	checkpoint := env.AfterCommit(ctx, t)

	expected := events.Expected(t, env.Relay.Schema, stored)
	for _, topic := range env.Topics {
		requireOK(t, scenario.CheckMessages(ctx, env.Kafka, topic, expected[topic]))
	}

	// Delivery can be visible in Kafka while its SQL update is still pending.
	for _, event := range stored {
		checkpoint.Wait(ctx, t, event)
	}

	checkMetrics(ctx, t, mode, len(stored))

	for _, topic := range env.Topics {
		requireOK(t, scenario.CheckEnd(ctx, env.Kafka, topic, int64(len(expected[topic]))))
	}
}

func checkRollback(ctx context.Context, t *testing.T, db *postgres.Client, events fixture.Events) {
	t.Helper()

	rolledBack, err := db.WriteEvents(ctx, events, postgres.RollbackTransaction)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range rolledBack {
		exists, err := db.OutboxExists(ctx, event)
		if err != nil || exists {
			t.Fatalf("event %v was not rolled back: %v", event, err)
		}
	}
}

func requireOK(t *testing.T, err error) {
	t.Helper()

	if err != nil {
		t.Fatal(err)
	}
}
