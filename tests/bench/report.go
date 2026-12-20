package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/fr33dman/gobox/tests/internal/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
)

type result struct {
	unique, duplicates int
	latencies          []time.Duration
	lastAppend         time.Time
}

const logAppendTimestamp = 1

func readResults(ctx context.Context, broker *kafka.Client, brokers []string, topic string, partitions int, written workload) (result, error) {
	assignments := make(map[int32]kgo.Offset)
	endOffsets := make(map[int32]int64)
	var remaining int64
	for partition := 0; partition < partitions; partition++ {
		end, err := broker.EndOffset(ctx, topic, partition)
		if err != nil {
			return result{}, err
		}
		if end > 0 {
			assignments[int32(partition)] = kgo.NewOffset().AtStart()
			endOffsets[int32(partition)] = end
			remaining += end
		}
	}
	if remaining == 0 {
		return result{}, nil
	}

	// franz-go decodes the broker's LogAppendTime from the batch timestamp
	// and exposes the timestamp type so we can verify what was measured.
	reader, err := kgo.NewClient(kgo.SeedBrokers(brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: assignments}))
	if err != nil {
		return result{}, err
	}
	defer reader.Close()

	return consumeResults(ctx, reader, topic, written, endOffsets, remaining)
}

func consumeResults(ctx context.Context, reader *kgo.Client, topic string, written workload, endOffsets map[int32]int64, remaining int64) (result, error) {
	stats := result{latencies: make([]time.Duration, 0, len(written.commits))}
	seen := make(map[string]bool, len(written.commits))
	nextOffsets := make(map[int32]int64)
	for remaining > 0 {
		fetches := reader.PollRecords(ctx, 1024)
		if err := fetches.Err(); err != nil {
			return result{}, fmt.Errorf("read %s: %w", topic, errors.Join(err, context.Cause(ctx)))
		}
		for _, message := range fetches.Records() {
			if message.Offset >= endOffsets[message.Partition] {
				continue
			}
			offset := nextOffsets[message.Partition]
			if message.Offset != offset {
				return result{}, fmt.Errorf("partition %d: expected offset %d, got %d", message.Partition, offset, message.Offset)
			}
			if err := stats.record(message, written, seen); err != nil {
				return result{}, err
			}
			nextOffsets[message.Partition]++
			remaining--
		}
	}
	return stats, nil
}

func (stats *result) record(message *kgo.Record, written workload, seen map[string]bool) error {
	var id string
	for _, header := range message.Headers {
		if header.Key == "id" {
			id = string(header.Value)
			break
		}
	}
	committedAt, ok := written.commits[id]
	if !ok {
		return fmt.Errorf("unexpected event ID %q at Kafka partition %d offset %d", id, message.Partition, message.Offset)
	}

	if message.Attrs.TimestampType() != logAppendTimestamp {
		return fmt.Errorf("event %s does not carry a LogAppendTime timestamp", id)
	}

	// Kafka record timestamps have millisecond resolution. Compare both clocks at that precision.
	delay := message.Timestamp.Sub(committedAt.Truncate(time.Millisecond))
	if delay < 0 {
		return fmt.Errorf("event %s has a broker timestamp before commit: check LogAppendTime and clock synchronization", id)
	}
	if seen[id] {
		stats.duplicates++
		return nil
	}
	seen[id] = true
	stats.unique++
	stats.latencies = append(stats.latencies, delay)
	if message.Timestamp.After(stats.lastAppend) {
		stats.lastAppend = message.Timestamp
	}
	return nil
}

func summarizeDelivery(written workload, stats result, wal walReport) deliveryReport {
	report := deliveryReport{
		Unique: stats.unique, Duplicates: stats.duplicates,
		Missing: len(written.commits) - stats.unique, WAL: wal,
	}
	if stats.unique == 0 {
		return report
	}
	latency := summarizeLatency(stats.latencies)
	report.Latency = &latency
	elapsed := stats.lastAppend.Sub(written.firstCommit.Truncate(time.Millisecond))
	report.ElapsedSeconds = elapsed.Seconds()
	report.LastCommitToAppendMS = milliseconds(max(0, stats.lastAppend.Sub(written.lastCommit.Truncate(time.Millisecond))))
	if elapsed > 0 {
		report.EventsPerSecond = float64(stats.unique) / elapsed.Seconds()
	}
	return report
}

func printWriteReport(out io.Writer, mode benchmarkCase, report writeReport) {
	_, _ = fmt.Fprintf(out, "%s write: events=%d transactions=%d elapsed=%.3fs written_events/s=%.1f\n",
		mode, report.Events, report.Transactions, report.ElapsedSeconds, report.EventsPerSecond)
	printLatency(out, "postgres_commit", report.Commit)
	printLatency(out, "postgres_transaction", report.Transaction)
}

func printDeliveryResult(out io.Writer, mode benchmarkCase, report deliveryReport) {
	_, _ = fmt.Fprintf(out, "%s delivery: unique=%d duplicates=%d missing=%d\n",
		mode, report.Unique, report.Duplicates, report.Missing)
	if report.Latency != nil {
		printLatency(out, "commit_to_kafka", *report.Latency)
		_, _ = fmt.Fprintf(out, "  first_commit_to_last_append=%.3fs last_commit_to_last_append=%.3fms delivered_events/s=%.1f\n",
			report.ElapsedSeconds, report.LastCommitToAppendMS, report.EventsPerSecond)
	}
}

func printLatency(out io.Writer, label string, report latencyReport) {
	_, _ = fmt.Fprintf(out, "  %s p50=%.3fms p95=%.3fms p99=%.3fms\n", label, report.P50, report.P95, report.P99)
}

// percentile uses the nearest rank in the sorted latency samples.
func percentile(samples []time.Duration, percent int) time.Duration {
	rank := (len(samples)*percent + 99) / 100
	return samples[rank-1]
}
