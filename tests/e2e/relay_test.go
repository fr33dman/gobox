//go:build e2e

package e2e

import (
	"context"
	"testing"

	"github.com/fr33dman/gobox/tests/internal/relay"
)

// startRelay ties the relay lifetime and failure reporting to the test.
func startRelay(ctx context.Context, t *testing.T, cfg relay.Config) context.Context {
	t.Helper()

	process, err := relay.Start(ctx, cfg)
	requireOK(t, err)

	// Stop the process before printing its captured output.
	t.Cleanup(func() {
		logs, err := process.Stop()
		if err != nil {
			t.Errorf("stop relay: %v", err)
		}
		if t.Failed() {
			t.Logf("relay logs:\n%s", logs)
		}
	})
	return process.Context()
}
