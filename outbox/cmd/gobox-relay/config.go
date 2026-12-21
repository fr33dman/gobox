package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/fr33dman/gobox/outbox/internal/kafka"
	"github.com/fr33dman/gobox/outbox/internal/postgres/polling"
	"github.com/fr33dman/gobox/outbox/internal/postgres/replication"
)

type (
	mode string

	config struct {
		mode        mode
		dsn         string
		metricsAddr string
		polling     polling.Config
		replication replication.Config
		kafka       kafka.Config
	}
)

const (
	defaultMetricsAddr = ":9090"

	pollingMode     mode = "polling"
	replicationMode mode = "replication"
)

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
	flag.StringVar(&cfg.metricsAddr, "metrics-addr", defaultMetricsAddr, "listen address for Prometheus /metrics")

	flag.Parse()

	cfg.mode = mode(*readMode)
	cfg.polling.Schema = *schema
	cfg.replication.Schema = *schema
	cfg.dsn = os.Getenv("GOBOX_DATABASE_URL")
	for broker := range strings.SplitSeq(os.Getenv("GOBOX_KAFKA_BROKERS"), ",") {
		cfg.kafka.Brokers = append(cfg.kafka.Brokers, strings.TrimSpace(broker))
	}

	return cfg
}

func (cfg config) validate() error {
	if strings.TrimSpace(cfg.metricsAddr) == "" {
		return errors.New("metrics-addr must not be empty")
	}
	if cfg.mode != pollingMode && cfg.mode != replicationMode {
		return fmt.Errorf("invalid mode %q (expected polling or replication)", cfg.mode)
	}
	if strings.TrimSpace(cfg.dsn) == "" || len(cfg.kafka.Brokers) == 0 {
		return errors.New("GOBOX_DATABASE_URL and GOBOX_KAFKA_BROKERS are required")
	}
	if slices.Contains(cfg.kafka.Brokers, "") {
		return errors.New("GOBOX_KAFKA_BROKERS contains an empty address")
	}
	if cfg.kafka.Timeout <= 0 {
		return errors.New("publish-timeout must be positive")
	}

	return nil
}
