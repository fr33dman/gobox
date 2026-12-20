package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/tests/internal/postgres"
	"github.com/fr33dman/gobox/tests/internal/relay"
	"github.com/fr33dman/gobox/tests/internal/setup"
	kafkago "github.com/segmentio/kafka-go"
)

const (
	aggregateType   = "documents"
	aggregateCount  = 1024
	setupTimeout    = 30 * time.Second
	writeTimeout    = 15 * time.Second
	checkpointDelay = 20 * time.Millisecond
)

type workload struct {
	commits          map[string]time.Time
	firstCommit      time.Time
	lastCommit       time.Time
	writeElapsed     time.Duration
	initialWAL       string
	beforeFinalBatch string
	commitTimes      []time.Duration
	transactionTimes []time.Duration
}

func runMode(ctx context.Context, cfg config, mode benchmarkCase) error {
	schema := fmt.Sprintf("bench_%s_%d", strings.ReplaceAll(string(mode), "-", "_"), time.Now().UnixNano())
	topic := schema + "." + aggregateType
	env, err := prepareRun(ctx, cfg, mode, schema, topic)
	if err != nil {
		return err
	}
	defer env.Close()

	if !mode.delivers() {
		return measureCase(ctx, cfg, mode, env, topic)
	}
	return runWithRelay(ctx, cfg, mode, schema, topic, env)
}

func runWithRelay(ctx context.Context, cfg config, mode benchmarkCase, schema, topic string, env *setup.Environment) (runErr error) {
	relayConfig := relay.Config{
		Binary: cfg.binary, Mode: string(mode), Schema: schema, TopicPrefix: schema, Slot: schema,
		Publication: schema, DatabaseURL: cfg.dsn, Brokers: cfg.brokers,
	}
	if mode == polling {
		relayConfig.BatchSize = cfg.relayBatch
		relayConfig.PollInterval = cfg.pollInterval
	}
	process, err := relay.Start(ctx, relayConfig)
	if err != nil {
		return err
	}
	defer func() {
		logs, stopErr := process.Stop()
		if (runErr != nil || stopErr != nil) && logs != "" {
			runErr = errors.Join(runErr, fmt.Errorf("relay output:\n%s", strings.TrimSpace(logs)))
		}
		runErr = errors.Join(runErr, stopErr)
	}()

	return measureCase(process.Context(), cfg, mode, env, topic) //nolint:contextcheck // Start derives this context from ctx and cancels it on relay exit.
}

func measureCase(ctx context.Context, cfg config, mode benchmarkCase, env *setup.Environment, topic string) error {
	before, err := readDatabaseSnapshot(ctx, env.Postgres, cfg.containerCPU)
	if err != nil {
		return err
	}
	written, err := writeWorkload(ctx, env.Postgres, cfg)
	if err != nil {
		return err
	}
	database, err := measureDatabase(ctx, env.Postgres, mode, written, before, cfg.containerCPU)
	if err != nil {
		return err
	}
	report := caseReport{
		Version: 1, Mode: mode, Write: summarizeWrite(written), Database: database,
		Config: workloadConfig{
			Events: cfg.events, TargetRate: cfg.rate, TransactionSize: cfg.batch,
			PayloadBytes: cfg.payload, Partitions: cfg.partitions, PollingBatch: cfg.relayBatch,
			PollIntervalMS: milliseconds(cfg.pollInterval),
		},
	}
	printWriteReport(cfg.console(), mode, report.Write)
	printDatabaseReport(cfg.console(), database, cfg.containerCPU)

	if mode.delivers() {
		report.Delivery, err = measureDelivery(ctx, cfg, mode, env, topic, written)
		if err != nil {
			return err
		}
	}
	if err := exportReport(cfg, report); err != nil {
		return err
	}
	if report.Delivery != nil && report.Delivery.Missing > 0 {
		return fmt.Errorf("missing %d events", report.Delivery.Missing)
	}
	return nil
}

func measureDelivery(ctx context.Context, cfg config, mode benchmarkCase, env *setup.Environment, topic string, written workload) (*deliveryReport, error) {
	drainCtx, cancelDrain := context.WithTimeout(ctx, cfg.drainTimeout)
	defer cancelDrain()
	if err := waitForDrain(drainCtx, env.Postgres, mode, written); err != nil {
		return nil, err
	}
	wal, err := measureWAL(ctx, env.Postgres, mode, written.initialWAL)
	if err != nil {
		return nil, err
	}

	printWALReport(cfg.console(), "after_drain", wal)

	// Read after the relay drains. Broker timestamps exclude consumer fetch latency.
	readCtx, cancelRead := context.WithTimeout(ctx, cfg.drainTimeout)
	defer cancelRead()
	result, err := readResults(readCtx, env.Kafka, cfg.brokerAddresses(), topic, cfg.partitions, written)
	if err != nil {
		return nil, err
	}
	report := summarizeDelivery(written, result, wal)
	printDeliveryResult(cfg.console(), mode, report)
	return &report, nil
}

func prepareRun(ctx context.Context, cfg config, mode benchmarkCase, schema, topic string) (*setup.Environment, error) {
	ctx, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	setupConfig := setup.Config{
		DatabaseURL: cfg.dsn, Schema: schema, Replication: mode.usesSlot(),
	}
	if mode.delivers() {
		setupConfig.Brokers = cfg.brokerAddresses()
		setupConfig.Topics = []kafkago.TopicConfig{{
			Topic: topic, NumPartitions: cfg.partitions, ReplicationFactor: 1,
			ConfigEntries: []kafkago.ConfigEntry{{ConfigName: "message.timestamp.type", ConfigValue: "LogAppendTime"}},
		}}
	}
	env, err := setup.Prepare(ctx, setupConfig)
	if err != nil {
		return nil, err
	}
	if err := env.Postgres.CheckCommitTimestamps(ctx); err != nil {
		env.Close()
		return nil, err
	}
	if mode.delivers() {
		if err := waitForTopic(ctx, env, topic, cfg.partitions); err != nil {
			env.Close()
			return nil, err
		}
	}
	return env, nil
}

// waitForTopic waits for each partition leader to answer before starting the workload.
func waitForTopic(ctx context.Context, env *setup.Environment, topic string, partitions int) error {
	for partition := 0; partition < partitions; partition++ {
		for {
			_, err := env.Kafka.EndOffset(ctx, topic, partition)
			if err == nil {
				break
			}
			if waitErr := waitUntil(ctx, time.Now().Add(checkpointDelay)); waitErr != nil {
				return fmt.Errorf("wait for Kafka topic %s partition %d: %w", topic, partition, errors.Join(err, waitErr))
			}
		}
	}
	return nil
}

func writeWorkload(ctx context.Context, db *postgres.Client, cfg config) (workload, error) {
	initialWAL, err := db.CurrentWALPosition(ctx)
	if err != nil {
		return workload{}, err
	}
	written := workload{commits: make(map[string]time.Time, cfg.events), initialWAL: initialWAL}
	payload := strings.Repeat("x", cfg.payload)
	start := time.Now()
	for first := 0; first < cfg.events; {
		// Pace against the original schedule so transaction time counts against the target rate.
		target := start.Add(time.Duration(first) * time.Second / time.Duration(cfg.rate))
		if err := waitUntil(ctx, target); err != nil {
			return workload{}, err
		}
		last := first + min(cfg.batch, cfg.events-first)
		if last == cfg.events {
			written.beforeFinalBatch, err = db.CurrentWALPosition(ctx)
			if err != nil {
				return workload{}, err
			}
		}

		events := workloadEvents(first, last, payload)
		writeCtx, cancel := context.WithTimeout(ctx, writeTimeout)
		measurement, err := db.WriteMeasuredBatch(writeCtx, events)
		cancel()
		if err != nil {
			return workload{}, fmt.Errorf("write events %d through %d: %w", first, last-1, errors.Join(err, context.Cause(ctx)))
		}
		if first == 0 {
			written.firstCommit = measurement.CommittedAt
		}
		written.lastCommit = measurement.CommittedAt
		written.commitTimes = append(written.commitTimes, measurement.Commit)
		written.transactionTimes = append(written.transactionTimes, measurement.Transaction)
		for _, event := range measurement.Events {
			written.commits[postgres.EventID(event).String()] = measurement.CommittedAt
		}
		first = last
	}
	written.writeElapsed = time.Since(start)
	return written, nil
}

func workloadEvents(first, last int, payload string) []outbox.Event {
	events := make([]outbox.Event, last-first)
	for index := first; index < last; index++ {
		events[index-first] = outbox.Event{
			AggregateType: aggregateType, AggregateId: fmt.Sprintf("document-%04d", index%aggregateCount),
			EventType: "document.updated", Payload: payload, Headers: "{}",
			DedupKey: fmt.Sprintf("bench-event-%d", index), Seq: index/aggregateCount + 1,
		}
	}
	return events
}

func waitForDrain(ctx context.Context, db *postgres.Client, mode benchmarkCase, written workload) error {
	ticker := time.NewTicker(checkpointDelay)
	defer ticker.Stop()
	for {
		var complete bool
		var err error
		if mode == replication {
			complete, err = db.ReplicationAdvancedPast(ctx, written.beforeFinalBatch)
		} else {
			var count int
			count, err = db.PublishedCount(ctx)
			complete = count == len(written.commits)
		}
		if err != nil {
			return fmt.Errorf("read relay checkpoint: %w", errors.Join(err, context.Cause(ctx)))
		}
		if complete {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("relay did not drain: %w", context.Cause(ctx))
		case <-ticker.C:
		}
	}
}

func waitUntil(ctx context.Context, target time.Time) error {
	if delay := time.Until(target); delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
	}
	return context.Cause(ctx)
}
