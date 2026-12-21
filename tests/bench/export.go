package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"
)

type (
	latencyReport struct {
		P50 float64 `json:"p50_ms"`
		P95 float64 `json:"p95_ms"`
		P99 float64 `json:"p99_ms"`
	}

	writeReport struct {
		Events          int           `json:"events"`
		Transactions    int           `json:"transactions"`
		ElapsedSeconds  float64       `json:"elapsed_seconds"`
		EventsPerSecond float64       `json:"events_per_second"`
		Commit          latencyReport `json:"commit"`
		Transaction     latencyReport `json:"transaction"`
	}

	deliveryReport struct {
		Unique               int            `json:"unique"`
		Duplicates           int            `json:"duplicates"`
		Missing              int            `json:"missing"`
		Latency              *latencyReport `json:"commit_to_kafka,omitempty"`
		ElapsedSeconds       float64        `json:"first_commit_to_last_append_seconds"`
		LastCommitToAppendMS float64        `json:"last_commit_to_last_append_ms"`
		EventsPerSecond      float64        `json:"events_per_second"`
		WAL                  walReport      `json:"wal_after_drain"`
	}

	workloadConfig struct {
		Events          int     `json:"events"`
		TargetRate      int     `json:"target_events_per_second"`
		TransactionSize int     `json:"transaction_size"`
		PayloadBytes    int     `json:"payload_bytes"`
		Partitions      int     `json:"partitions"`
		PollingBatch    int     `json:"polling_batch"`
		PollIntervalMS  float64 `json:"poll_interval_ms"`
	}

	caseReport struct {
		Version  int             `json:"version"`
		Mode     benchmarkCase   `json:"mode"`
		Config   workloadConfig  `json:"config"`
		Write    writeReport     `json:"write"`
		Database databaseReport  `json:"database"`
		Delivery *deliveryReport `json:"delivery,omitempty"`
	}
)

func summarizeWrite(written workload) writeReport {
	return writeReport{
		Events:          len(written.commits),
		Transactions:    len(written.commitTimes),
		ElapsedSeconds:  written.writeElapsed.Seconds(),
		EventsPerSecond: float64(len(written.commits)) / written.writeElapsed.Seconds(),
		Commit:          summarizeLatency(written.commitTimes),
		Transaction:     summarizeLatency(written.transactionTimes),
	}
}

func summarizeLatency(samples []time.Duration) latencyReport {
	slices.Sort(samples)

	return latencyReport{
		P50: milliseconds(percentile(samples, 50)),
		P95: milliseconds(percentile(samples, 95)),
		P99: milliseconds(percentile(samples, 99)),
	}
}

func milliseconds(duration time.Duration) float64 {
	return float64(duration) / float64(time.Millisecond)
}

func exportReport(cfg config, report caseReport) error {
	if !cfg.reportStdout && cfg.reportDir == "" {
		return nil
	}

	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return fmt.Errorf("encode %s report: %w", report.Mode, err)
	}
	data = append(data, '\n')

	if cfg.reportStdout {
		if _, err := os.Stdout.Write(data); err != nil {
			return fmt.Errorf("write benchmark report to stdout: %w", err)
		}
		return nil
	}

	file := filepath.Join(cfg.reportDir, string(report.Mode)+".json")
	if err := os.WriteFile(file, data, 0o600); err != nil {
		return fmt.Errorf("write benchmark report: %w", err)
	}

	return nil
}
