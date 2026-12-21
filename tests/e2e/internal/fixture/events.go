// Package fixture loads outbox test data and derives the expected Kafka records.
package fixture

import (
	_ "embed"
	"encoding/json"
	"maps"
	"slices"
	"testing"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/tests/internal/postgres"
)

// Events contains the original writer inputs in insertion order.
type Events []outbox.Event

//go:embed test-data.json
var data []byte

// Load decodes an independent set of inputs for this scenario.
func Load(t *testing.T) Events {
	t.Helper()

	var events Events
	if err := json.Unmarshal(data, &events); err != nil {
		t.Fatalf("decode event fixture: %v", err)
	}
	if len(events) == 0 {
		t.Fatal("empty event fixture")
	}

	return events
}

// Topics returns one sorted topic per aggregate type.
func (events Events) Topics(prefix string) []string {
	names := make(map[string]struct{})
	for _, event := range events {
		names[prefix+"."+event.AggregateType] = struct{}{}
	}

	return slices.Sorted(maps.Keys(names))
}

// Expected pairs database IDs with the original inputs, independently of the
// writer's JSON encoding. Records within a topic may arrive in any order.
func (events Events) Expected(t *testing.T, prefix string, stored []outbox.Event) map[string]map[string]outbox.Event {
	t.Helper()

	if len(stored) != len(events) {
		t.Fatalf("stored %d events, want %d", len(stored), len(events))
	}

	byTopic := make(map[string]map[string]outbox.Event)
	for i, event := range events {
		event.Id = stored[i].Id
		topic := prefix + "." + event.AggregateType
		if byTopic[topic] == nil {
			byTopic[topic] = make(map[string]outbox.Event)
		}

		id := postgres.EventID(event).String()
		if _, exists := byTopic[topic][id]; exists {
			t.Fatalf("duplicate stored ID %s", id)
		}
		byTopic[topic][id] = event
	}

	return byTopic
}
