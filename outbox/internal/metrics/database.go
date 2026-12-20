package metrics

import (
	"context"
	"time"

	"github.com/fr33dman/gobox/outbox/internal/postgres"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

type databaseMetrics struct {
	pool   *pgxpool.Pool
	schema string
	slot   string

	scrapeOK *prometheus.Desc
	pending  *prometheus.Desc
	oldest   *prometheus.Desc
	lag      *prometheus.Desc
	retained *prometheus.Desc
}

const scrapeTimeout = 2 * time.Second

func newDatabaseMetrics(pool *pgxpool.Pool, schema, slot string) *databaseMetrics {
	return &databaseMetrics{
		pool:   pool,
		schema: schema,
		slot:   slot,

		scrapeOK: prometheus.NewDesc("database_scrape_success", "Whether the relay could read its PostgreSQL metrics.", nil, nil),
		pending:  prometheus.NewDesc("backlog_events", "Outbox rows without a persisted publication time.", nil, nil),
		oldest:   prometheus.NewDesc("oldest_pending_age_seconds", "Age of the oldest pending row since creation, or zero if empty.", nil, nil),
		lag:      prometheus.NewDesc("replication_lag_bytes", "WAL bytes since the slot's confirmed flush position.", nil, nil),
		retained: prometheus.NewDesc("retained_wal_bytes", "WAL bytes since the slot's restart position.", nil, nil),
	}
}

// Describe exposes WAL metrics only for a replication slot.
func (m *databaseMetrics) Describe(ch chan<- *prometheus.Desc) {
	ch <- m.scrapeOK
	ch <- m.pending
	ch <- m.oldest
	if m.slot != "" {
		ch <- m.lag
		ch <- m.retained
	}
}

// Collect omits database values on failure so a failed query cannot look like an empty backlog.
func (m *databaseMetrics) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), scrapeTimeout)
	defer cancel()

	gauge := func(desc *prometheus.Desc, value float64) {
		ch <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, value)
	}

	stats, err := postgres.ReadMetrics(ctx, m.pool, m.schema, m.slot)
	if err != nil {
		gauge(m.scrapeOK, 0)
		return
	}

	gauge(m.scrapeOK, 1)
	gauge(m.pending, float64(stats.Pending))
	gauge(m.oldest, stats.OldestSeconds)
	if m.slot != "" {
		gauge(m.lag, stats.LagBytes)
		gauge(m.retained, stats.RetainedBytes)
	}
}
