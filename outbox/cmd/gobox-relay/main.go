// Command gobox-relay publishes PostgreSQL outbox events to Kafka.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/fr33dman/gobox/outbox/internal/kafka"
	"github.com/fr33dman/gobox/outbox/internal/metrics"
	"github.com/fr33dman/gobox/outbox/internal/postgres/polling"
	"github.com/fr33dman/gobox/outbox/internal/postgres/replication"
	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
)

func main() {
	cfg := readConfig()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	err := run(ctx, cfg)
	stopped := ctx.Err() != nil
	stop()

	if err != nil && (!stopped || !errors.Is(err, context.Canceled)) {
		fmt.Fprintf(os.Stderr, "gobox-relay: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg config) error {
	if err := cfg.validate(); err != nil {
		return err
	}

	poolCfg, err := pgxpool.ParseConfig(cfg.dsn)
	if err != nil {
		return errors.New("invalid GOBOX_DATABASE_URL")
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return fmt.Errorf("create PostgreSQL pool: %w", err)
	}
	defer pool.Close()

	var source relay.Source
	var telemetry *metrics.Metrics
	switch cfg.mode {
	case pollingMode:
		source = &polling.Poller{Pool: pool, Config: cfg.polling}
		telemetry = metrics.New(pool, cfg.polling.Schema, "")
	case replicationMode:
		reader, err := replication.NewReader(pool, cfg.replication)
		if err != nil {
			return err
		}
		source = reader
		telemetry = metrics.New(pool, cfg.replication.Schema, cfg.replication.Slot)
	}

	// Reserve the endpoint before either source can publish or advance its checkpoint.
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", cfg.metricsAddr)
	if err != nil {
		return fmt.Errorf("listen for metrics on %s: %w", cfg.metricsAddr, err)
	}

	slog.Info("metrics listener ready", "address", listener.Addr().String(), "mode", cfg.mode)

	publisher := kafka.NewPublisher(cfg.kafka)
	defer func() { _ = publisher.Close() }()
	publish := telemetry.WrapPublisher(publisher.Publish)

	group, ctx := errgroup.WithContext(ctx)
	serveCtx, stop := context.WithCancel(ctx)
	group.Go(func() error { return telemetry.Serve(serveCtx, listener) })
	group.Go(func() error {
		defer stop()
		return source.Run(ctx, publish)
	})

	if err := group.Wait(); err != nil {
		return fmt.Errorf("run relay: %w", err)
	}

	return nil
}
