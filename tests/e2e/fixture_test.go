//go:build e2e

package e2e

import (
	_ "embed"
	"encoding/json"
	"slices"
	"sync"
	"testing"

	"github.com/fr33dman/gobox/outbox"
)

//go:embed test-data.json
var testData []byte

// decodeFixtureEvents caches the decoded fixture or the error from the first attempt.
var decodeFixtureEvents = sync.OnceValues(func() ([]outbox.Event, error) {
	var events []outbox.Event
	err := json.Unmarshal(testData, &events)
	return events, err
})

// loadFixtureEvents returns a copy of the embedded fixture for the current scenario.
func loadFixtureEvents(t *testing.T) []outbox.Event {
	t.Helper()

	events, err := decodeFixtureEvents()
	if err != nil {
		t.Fatalf("decode test-data.json: %v", err)
	}

	// Give each caller its own slice so it cannot change the cached fixture.
	return slices.Clone(events)
}
