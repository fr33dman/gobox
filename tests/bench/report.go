package main

import (
	"fmt"
	"io"
	"time"
)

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
	const fullPercent = 100
	rank := (len(samples)*percent + fullPercent - 1) / fullPercent
	return samples[rank-1]
}
