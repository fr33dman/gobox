package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fr33dman/gobox/tests/internal/kafka"
	"github.com/fr33dman/gobox/tests/internal/postgres"
	"github.com/fr33dman/gobox/tests/internal/relay"
	"github.com/fr33dman/gobox/tests/internal/setup"
)

const checkpointDelay = 20 * time.Millisecond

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
		Binary:      cfg.binary,
		Mode:        string(mode),
		Schema:      schema,
		DatabaseURL: cfg.dsn,
		Brokers:     cfg.brokers,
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

	return measureCase(process.Context(), cfg, mode, env, topic) //nolint:contextcheck // The process context derives from ctx.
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
		Version:  1,
		Mode:     mode,
		Write:    summarizeWrite(written),
		Database: database,
		Config: workloadConfig{
			Events:          cfg.events,
			TargetRate:      cfg.rate,
			TransactionSize: cfg.batch,
			PayloadBytes:    cfg.payload,
			Partitions:      cfg.partitions,
			PollingBatch:    cfg.relayBatch,
			PollIntervalMS:  milliseconds(cfg.pollInterval),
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

func measureDelivery(ctx context.Context, cfg config, mode benchmarkCase,
	env *setup.Environment, topic string, written workload,
) (*deliveryReport, error) {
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

	result, err := readResults(readCtx, env.Kafka, kafka.Addresses(cfg.brokers), topic, cfg.partitions, written)
	if err != nil {
		return nil, err
	}

	report := summarizeDelivery(written, result, wal)
	printDeliveryResult(cfg.console(), mode, report)

	return &report, nil
}

func waitForDrain(ctx context.Context, db *postgres.Client, mode benchmarkCase, written workload) error {
	ticker := time.NewTicker(checkpointDelay)
	defer ticker.Stop()

	for {
		var complete bool
		var err error
		if mode == replication {
			complete, err = db.ReplicationReached(ctx, written.afterFinalBatch)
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
