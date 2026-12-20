//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/tests/internal/kafka"
	kafkago "github.com/segmentio/kafka-go"
)

const (
	testPartition = 0
	testFetchWait = 250 * time.Millisecond
)

// checkTopicMessages matches records to fixture events by ID and rejects unexpected or duplicate records.
func checkTopicMessages(ctx context.Context, client *kafka.Client, topic string, expected map[string]outbox.Event) error {
	// Read the test partition directly, without consumer-group offsets.
	reader := client.NewReader(topic, testPartition, testFetchWait)
	defer func() { _ = reader.Close() }()

	// Read the expected number of messages and track IDs to detect duplicate deliveries.
	seen := make(map[string]bool, len(expected))
	for offset := 0; offset < len(expected); offset++ {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			return fmt.Errorf("read topic %s after %d/%d messages: %w", topic, offset, len(expected), errors.Join(err, context.Cause(ctx)))
		}
		// Extract the event ID from the Kafka headers and use it to look up the expected record.
		headers := make(map[string]string, len(msg.Headers))
		for _, header := range msg.Headers {
			headers[header.Key] = string(header.Value)
		}
		id := headers["id"]
		event, ok := expected[id]
		if !ok || seen[id] {
			return fmt.Errorf("unexpected or duplicate event %q in %s at offset %d", id, topic, msg.Offset)
		}
		// Count the ID as seen only after verifying that it belongs to the expected set.
		seen[id] = true
		if err := checkMessage(msg, topic, event, headers); err != nil {
			return fmt.Errorf("check event %s in %s at offset %d: %w", id, topic, msg.Offset, err)
		}
	}
	return nil
}

// checkMessage compares the Kafka topic, key, event type, payload, and headers with the fixture.
func checkMessage(msg kafkago.Message, topic string, event outbox.Event, headers map[string]string) error {
	// Check routing information and the event type independently of the payload.
	if msg.Topic != topic || string(msg.Key) != event.AggregateId {
		return fmt.Errorf("Kafka topic/key = %q/%q, want %q/%q", msg.Topic, msg.Key, topic, event.AggregateId)
	}
	if headers["type"] != event.EventType {
		return fmt.Errorf("Kafka event %s type = %q, want %q", headers["id"], headers["type"], event.EventType)
	}

	// GoBoX stores payload and headers as JSON strings. Decode that outer string before comparing fixture values.
	for _, field := range []struct{ name, stored, want string }{
		{"payload", string(msg.Value), event.Payload},
		{"headers", headers["headers"], event.Headers},
	} {
		var got string
		if err := json.Unmarshal([]byte(field.stored), &got); err != nil || got != field.want {
			return fmt.Errorf("Kafka %s = %q, want JSON string containing %q", field.name, field.stored, field.want)
		}
	}
	return nil
}

// checkTopicEnd verifies that no extra records arrived in the test partition.
func checkTopicEnd(ctx context.Context, client *kafka.Client, topic string, want int64) error {
	end, err := client.EndOffset(ctx, topic, testPartition)
	if err != nil {
		return err
	}
	if end != want {
		return fmt.Errorf("Kafka topic %s end offset = %d, want %d after all committed events", topic, end, want)
	}
	return nil
}
