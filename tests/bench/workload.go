package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/tests/internal/postgres"
)

type workload struct {
	commits          map[string]time.Time
	firstCommit      time.Time
	lastCommit       time.Time
	writeElapsed     time.Duration
	initialWAL       string
	afterFinalBatch  string
	commitTimes      []time.Duration
	transactionTimes []time.Duration
}

const (
	aggregateType  = "documents"
	aggregateCount = 1024
	writeTimeout   = 15 * time.Second
)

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

	// A keepalive can acknowledge unrelated WAL before the final batch commits.
	written.afterFinalBatch, err = db.CurrentWALPosition(ctx)
	if err != nil {
		return workload{}, err
	}

	return written, nil
}

func workloadEvents(first, last int, payload string) []outbox.Event {
	events := make([]outbox.Event, last-first)
	for index := first; index < last; index++ {
		events[index-first] = outbox.Event{
			AggregateType: aggregateType,
			AggregateId:   fmt.Sprintf("document-%04d", index%aggregateCount),
			EventType:     "document.updated",
			Payload:       payload,
			Headers:       "{}",
			DedupKey:      fmt.Sprintf("bench-event-%d", index),
			Seq:           index/aggregateCount + 1,
		}
	}

	return events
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
