//go:build e2e

package e2e

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/tests/internal/postgres"
)

const (
	scenarioTimeout  = 30 * time.Second
	pollingMode      = "polling"
	replicationMode  = "replication"
	testSchemaPrefix = "gobox_e2e_"
)

// testDelivery checks delivery of the committed fixture and verifies that rolled-back events stay out of Kafka.
func testDelivery(t *testing.T, testEvents []outbox.Event, relayMode string) {
	t.Helper()
	if len(testEvents) == 0 {
		t.Fatal("test-data.json contains no events")
	}

	// Give setup, writes, reads, and checkpoint checks one shared deadline.
	ctx, cancel := context.WithTimeout(t.Context(), scenarioTimeout)
	defer cancel()

	// Wait for setup to create all required database and Kafka resources before starting the relay.
	env := prepareDelivery(ctx, t, relayMode, testEvents)
	ctx = startRelay(ctx, t, env.relay)

	// Roll back the batch and verify that none of its assigned IDs remain in the outbox.
	rolledBack, err := env.Postgres.WriteEvents(ctx, testEvents, postgres.RollbackTransaction)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range rolledBack {
		exists, err := env.Postgres.OutboxExists(ctx, event)
		if err != nil || exists {
			t.Fatalf("event %v was not rolled back: %v", event, err)
		}
	}

	// Capture the WAL position before committing so replication must advance past it.
	// Polling uses published_at on the committed rows as its checkpoint.
	checkpoint := deliveryCheckpoint(ctx, t, env.Postgres, relayMode)
	stored, err := env.Postgres.WriteEvents(ctx, testEvents, postgres.CommitTransaction)
	if err != nil {
		t.Fatal(err)
	}

	// Keep the fixture values as the expected contents and use only the IDs from PostgreSQL.
	expected := expectedEventsByTopic(env.relay.TopicPrefix, testEvents, stored)

	// Match each Kafka record by ID so records can arrive in any order.
	for _, topic := range env.topics {
		requireOK(t, checkTopicMessages(ctx, env.Kafka, topic, expected[topic]))
	}

	// A Kafka record can be visible before the relay persists its delivery progress.
	for _, event := range stored {
		waitForCheckpoint(ctx, t, event, checkpoint)
	}

	// Check the final record count for each topic to catch extra records after the expected batch.
	for _, topic := range env.topics {
		requireOK(t, checkTopicEnd(ctx, env.Kafka, topic, int64(len(expected[topic]))))
	}
}

// expectedEventsByTopic groups fixture events by topic and indexes them by their database-assigned IDs.
func expectedEventsByTopic(prefix string, fixture, stored []outbox.Event) map[string]map[string]outbox.Event {
	// Pair each fixture event with the assigned ID at the same position in the write result.
	byTopic := make(map[string]map[string]outbox.Event)
	for i, event := range fixture {
		event.Id = stored[i].Id
		topic := prefix + "." + event.AggregateType
		if byTopic[topic] == nil {
			byTopic[topic] = make(map[string]outbox.Event)
		}
		byTopic[topic][postgres.EventID(event).String()] = event
	}
	return byTopic
}

// requiredEnv returns a required environment variable or fails the test if it is empty.
func requiredEnv(t *testing.T, name string) string {
	t.Helper()

	// Treat an explicitly empty setting the same as a missing one.
	value := os.Getenv(name)
	if value == "" {
		t.Fatalf("%s is required", name)
	}
	return value
}

// requireOK fails the test at the call site if err is non-nil.
func requireOK(t *testing.T, err error) {
	t.Helper()

	// Report the failure at the caller via t.Helper.
	if err != nil {
		t.Fatal(err)
	}
}
