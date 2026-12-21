//go:build integration

package metrics

import (
	"strings"
	"testing"

	"github.com/fr33dman/gobox/outbox/internal/testpg"
)

func TestIntegrationDatabaseMetrics(t *testing.T) {
	ctx := t.Context()
	pool := testpg.NewOutbox(t, "gobox_metrics_test")
	testpg.Exec(t, pool, `INSERT INTO gobox_metrics_test.outbox
		(aggregate_type, aggregate_id, event_type, payload, published_at)
		VALUES ('docs', '1', 'created', '{}', NULL), ('docs', '2', 'created', '{}', now())`)

	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, "SELECT pg_create_logical_replication_slot('gobox_metrics_test', 'pgoutput', true)"); err != nil {
		t.Fatal(err)
	}

	metrics := New(pool, "gobox_metrics_test", "gobox_metrics_test")
	body := scrape(t, metrics.handler())
	for _, metric := range []string{
		`database_scrape_success{mode="replication"} 1`,
		`backlog_events{mode="replication"} 1`,
		`oldest_pending_age_seconds{mode="replication"} `,
		`replication_lag_bytes{mode="replication"} `,
		`retained_wal_bytes{mode="replication"} `,
	} {
		if !strings.Contains(body, "gobox_relay_"+metric) {
			t.Errorf("missing metric %s", metric)
		}
	}
}
