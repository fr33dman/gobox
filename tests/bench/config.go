package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"
)

type (
	benchmarkCase string

	config struct {
		reportDir            string
		reportStdout         bool
		dsn, brokers, binary string
		mode                 string
		events, rate, batch  int
		partitions, payload  int
		relayBatch           int
		pollInterval         time.Duration
		drainTimeout         time.Duration
		containerCPU         bool
	}
)

const (
	writeOnly   benchmarkCase = "write-only"
	writeSlot   benchmarkCase = "write-slot"
	polling     benchmarkCase = "polling"
	replication benchmarkCase = "replication"

	defaultPollingBatch = 500
	defaultPollInterval = 25 * time.Millisecond
)

func (c benchmarkCase) valid() bool {
	return c == writeOnly || c == writeSlot || c.delivers()
}

func (c benchmarkCase) delivers() bool {
	return c == polling || c == replication
}

func (c benchmarkCase) usesSlot() bool {
	return c == writeSlot || c == replication
}

func readConfig() config {
	cfg := config{
		dsn:     os.Getenv("GOBOX_DATABASE_URL"),
		brokers: os.Getenv("GOBOX_KAFKA_BROKERS"),
		binary:  os.Getenv("GOBOX_RELAY_BINARY"),
	}

	flag.StringVar(&cfg.mode, "mode", "both", "benchmark case (write-only, write-slot, polling, replication, both)")
	flag.IntVar(&cfg.events, "events", 5000, "number of events to write per run")
	flag.IntVar(&cfg.rate, "rate", 1000, "target events per second")
	flag.IntVar(&cfg.batch, "batch", 50, "events per PostgreSQL transaction")
	flag.IntVar(&cfg.partitions, "partitions", 4, "number of Kafka partitions")
	flag.IntVar(&cfg.payload, "payload-bytes", 256, "size of the generated payload string before JSON encoding")
	flag.IntVar(&cfg.relayBatch, "relay-batch", defaultPollingBatch, "maximum number of rows per polling batch")
	flag.DurationVar(&cfg.pollInterval, "poll-interval", defaultPollInterval, "wait after a polling query finds no pending rows")
	flag.DurationVar(&cfg.drainTimeout, "drain-timeout", time.Minute, "time allowed to drain the relay after the final write")
	flag.BoolVar(&cfg.containerCPU, "container-cpu", os.Getenv("GOBOX_BENCH_CONTAINER_CPU") == "on",
		"read PostgreSQL cgroup v2 CPU usage on the disposable Docker stack")
	flag.StringVar(&cfg.reportDir, "report-dir", "", "existing directory for benchmark JSON reports")
	flag.BoolVar(&cfg.reportStdout, "report-stdout", false, "write one case report as JSON to stdout")
	flag.Parse()

	return cfg
}

func (cfg config) validate() error {
	switch {
	case cfg.mode != "both" && !benchmarkCase(cfg.mode).valid():
		return fmt.Errorf("invalid benchmark mode %q", cfg.mode)
	case cfg.reportStdout && (cfg.mode == "both" || cfg.reportDir != ""):
		return errors.New("report-stdout requires a single case and cannot be combined with report-dir")
	}

	return cfg.validateWorkload()
}

func (cfg config) validateWorkload() error {
	switch {
	case cfg.events <= 0 || cfg.rate <= 0 || cfg.batch <= 0 || cfg.partitions <= 0 ||
		cfg.relayBatch <= 0 || cfg.payload < 0 || cfg.drainTimeout <= 0:
		return errors.New("events, rate, batch sizes, partitions, and drain timeout must be positive; payload bytes must be nonnegative")
	case cfg.pollInterval <= 0:
		return errors.New("poll-interval must be positive")
	case cfg.dsn == "":
		return errors.New("GOBOX_DATABASE_URL is required")
	case (cfg.mode == "both" || benchmarkCase(cfg.mode).delivers()) && (cfg.brokers == "" || cfg.binary == ""):
		return errors.New("GOBOX_KAFKA_BROKERS and GOBOX_RELAY_BINARY are required for delivery cases")
	}

	return nil
}

func (cfg config) console() io.Writer {
	if cfg.reportStdout {
		return os.Stderr
	}

	return os.Stdout
}
