//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/fr33dman/gobox/tests/e2e/internal/scenario"
)

// checkMetrics scrapes the default listener after every delivery checkpoint is durable.
func checkMetrics(ctx context.Context, t *testing.T, mode string, published int) {
	t.Helper()

	// Compose resolves the service name to the container IP. A loopback bind must fail this check.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://e2e:9090/metrics", nil)
	requireOK(t, err)
	resp, err := http.DefaultClient.Do(req)
	requireOK(t, err)
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("metrics returned %s", resp.Status)
	}
	data, err := io.ReadAll(resp.Body)
	requireOK(t, err)
	body := string(data)
	for name, value := range map[string]int{
		"published_events_total":  published,
		"database_scrape_success": 1,
		"backlog_events":          0,
		"in_flight_events":        0,
	} {
		want := fmt.Sprintf("gobox_relay_%s{mode=%q} %d\n", name, mode, value)
		if !strings.Contains(body, want) {
			t.Errorf("missing sample %q", want)
		}
	}

	for _, name := range []string{"replication_lag_bytes", "retained_wal_bytes"} {
		sample := fmt.Sprintf("gobox_relay_%s{mode=%q}", name, mode)
		if strings.Contains(body, sample) != (mode == scenario.Replication) {
			t.Errorf("unexpected availability of %s for %s", name, mode)
		}
	}
}
