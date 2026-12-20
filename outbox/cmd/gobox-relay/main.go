// Command gobox-relay publishes PostgreSQL outbox events to Kafka.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/fr33dman/gobox/outbox/internal/kafka"
	"github.com/fr33dman/gobox/outbox/internal/postgres/polling"
	"github.com/fr33dman/gobox/outbox/internal/postgres/replication"
	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/jackc/pgx/v5/pgxpool"
)

type mode string

const (
	pollingMode     mode = "polling"
	replicationMode mode = "replication"
)

type config struct {
	mode        mode
	dsn         string
	brokers     string
	polling     polling.Config
	replication replication.Config
	kafka       kafka.Config
}

func readConfig() config {
	var cfg config
	readMode := flag.String("mode", string(pollingMode), "outbox source: polling or replication")
	schema := flag.String("schema", "public", "PostgreSQL schema containing outbox")
	flag.DurationVar(&cfg.polling.Interval, "poll-interval", 250*time.Millisecond, "wait after a polling query finds no pending rows")
	flag.IntVar(&cfg.polling.BatchSize, "batch-size", 100, "maximum events per polling transaction")
	flag.StringVar(&cfg.replication.Slot, "slot", "gobox", "existing logical replication slot")
	flag.StringVar(&cfg.replication.Publication, "publication", "gobox", "existing PostgreSQL publication")
	flag.StringVar(&cfg.kafka.TopicPrefix, "topic-prefix", "", "optional Kafka topic prefix")
	flag.DurationVar(&cfg.kafka.Timeout, "publish-timeout", 10*time.Second, "maximum time to publish a batch")
	flag.Parse()

	cfg.mode = mode(*readMode)
	cfg.polling.Schema = *schema
	cfg.replication.Schema = *schema
	cfg.dsn = os.Getenv("GOBOX_DATABASE_URL")
	cfg.brokers = os.Getenv("GOBOX_KAFKA_BROKERS")
	return cfg
}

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
	if cfg.mode != pollingMode && cfg.mode != replicationMode {
		return fmt.Errorf("invalid mode %q (expected polling or replication)", cfg.mode)
	}
	if strings.TrimSpace(cfg.dsn) == "" || strings.TrimSpace(cfg.brokers) == "" {
		return errors.New("GOBOX_DATABASE_URL and GOBOX_KAFKA_BROKERS are required")
	}
	for broker := range strings.SplitSeq(cfg.brokers, ",") {
		broker = strings.TrimSpace(broker)
		if broker == "" {
			return errors.New("GOBOX_KAFKA_BROKERS contains an empty address")
		}
		cfg.kafka.Brokers = append(cfg.kafka.Brokers, broker)
	}
	if cfg.kafka.Timeout <= 0 {
		return errors.New("publish-timeout must be positive")
	}

	var source relay.Source
	switch cfg.mode {
	case pollingMode:
		poolCfg, err := pgxpool.ParseConfig(cfg.dsn)
		if err != nil {
			return errors.New("invalid GOBOX_DATABASE_URL")
		}
		pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
		if err != nil {
			return fmt.Errorf("create PostgreSQL pool: %w", err)
		}
		defer pool.Close()
		source = &polling.Poller{Pool: pool, Config: cfg.polling}
	case replicationMode:
		reader, err := replication.NewReader(cfg.dsn, cfg.replication)
		if err != nil {
			return err
		}
		source = reader
	}
	publisher := kafka.NewPublisher(cfg.kafka)
	defer func() { _ = publisher.Close() }()
	worker := relay.Relay{Source: source, Publisher: publisher}
	return worker.Run(ctx)
}
