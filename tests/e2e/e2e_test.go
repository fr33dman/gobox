//go:build e2e

package e2e

import "testing"

// TestPollingRelay checks delivery through SQL polling.
func TestPollingRelay(t *testing.T) {
	fixture := loadFixtureEvents(t)
	testDelivery(t, fixture, pollingMode)
}

// TestReplicationRelay checks delivery through a logical replication slot.
func TestReplicationRelay(t *testing.T) {
	fixture := loadFixtureEvents(t)
	testDelivery(t, fixture, replicationMode)
}
