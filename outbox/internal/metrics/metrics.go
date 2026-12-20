// Package metrics instruments relay publication and exposes Prometheus metrics.
package metrics

import (
	"context"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics owns a private registry and publication counters for one relay.
type Metrics struct {
	registry    *prometheus.Registry
	events      prometheus.Counter
	failures    prometheus.Counter
	duration    prometheus.Histogram
	inFlight    prometheus.Gauge
	lastSuccess prometheus.Gauge
}

// New registers the metrics for one outbox. Polling has no replication slot.
func New(pool *pgxpool.Pool, schema, slot string) *Metrics {
	mode := "polling"
	if slot != "" {
		mode = "replication"
	}

	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	register := prometheus.WrapRegistererWith(prometheus.Labels{"mode": mode}, registry)
	register = prometheus.WrapRegistererWithPrefix("gobox_relay_", register)
	factory := promauto.With(register)
	register.MustRegister(newDatabaseMetrics(pool, schema, slot))

	return &Metrics{
		registry: registry,
		events: factory.NewCounter(prometheus.CounterOpts{
			Name: "published_events_total",
			Help: "Events in fully acknowledged Kafka batches, including replays.",
		}),
		failures: factory.NewCounter(prometheus.CounterOpts{
			Name: "publish_errors_total",
			Help: "Failed Kafka publish calls.",
		}),
		duration: factory.NewHistogram(prometheus.HistogramOpts{
			Name:    "publish_duration_seconds",
			Help:    "Time spent publishing a batch to Kafka, including acknowledgement.",
			Buckets: prometheus.ExponentialBuckets(0.00025, 2, 17),
		}),
		inFlight: factory.NewGauge(prometheus.GaugeOpts{
			Name: "in_flight_events",
			Help: "Events currently awaiting Kafka acknowledgement.",
		}),
		lastSuccess: factory.NewGauge(prometheus.GaugeOpts{
			Name: "last_publish_timestamp_seconds",
			Help: "Unix time of the last successful publish, or zero before the first success.",
		}),
	}
}

// WrapPublisher accounts for each delivery without changing the broker receipts.
func (m *Metrics) WrapPublisher(next relay.Deliver) relay.Deliver {
	return func(ctx context.Context, events []outbox.Event) ([]relay.Receipt, error) {
		m.inFlight.Add(float64(len(events)))
		start := time.Now()

		receipts, err := next(ctx, events)

		m.duration.Observe(time.Since(start).Seconds())
		m.inFlight.Sub(float64(len(events)))
		if err != nil {
			m.failures.Inc()
			return nil, err
		}

		m.events.Add(float64(len(receipts)))
		m.lastSuccess.SetToCurrentTime()

		return receipts, nil
	}
}
