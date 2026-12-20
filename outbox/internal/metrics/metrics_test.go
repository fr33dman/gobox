package metrics

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func testPublish(_ context.Context, events []outbox.Event) ([]relay.Receipt, error) {
	if len(events) == 0 {
		return nil, errors.New("publish failed")
	}
	return []relay.Receipt{{ID: events[0].Id, PublishedAt: time.Now()}}, nil
}

func TestPublishMetricsOnDatabaseFailure(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	cfg, err := pgxpool.ParseConfig("postgres://localhost/test")
	if err != nil {
		t.Fatal(err)
	}
	cfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
		return errors.New("database unavailable")
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	metrics := New(pool, "public", "")
	publish := metrics.WrapPublisher(testPublish)
	if _, err := publish(ctx, []outbox.Event{{}}); err != nil {
		t.Fatal(err)
	}
	if _, err := publish(ctx, nil); err == nil {
		t.Fatal("missing publish error")
	}
	body := scrape(t, metrics.handler())
	for _, metric := range []string{
		`published_events_total{mode="polling"} 1`, `publish_errors_total{mode="polling"} 1`,
		`publish_duration_seconds_count{mode="polling"} 2`, `in_flight_events{mode="polling"} 0`,
		`database_scrape_success{mode="polling"} 0`,
	} {
		if !strings.Contains(body, "gobox_relay_"+metric) {
			t.Errorf("missing metric %s", metric)
		}
	}
	if strings.Contains(body, "gobox_relay_backlog_events") {
		t.Error("reported a backlog on database failure")
	}
}

func scrape(t *testing.T, handler http.Handler) string {
	t.Helper()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("metrics response: %d %s", response.Code, response.Body)
	}
	return response.Body.String()
}
