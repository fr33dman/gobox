package main

import (
	"testing"
	"time"
)

func TestSummarizeDelivery(t *testing.T) {
	t.Parallel()

	first := time.Unix(10, 900_000)
	last := first.Add(10 * time.Millisecond)
	written := workload{
		commits:     map[string]time.Time{"a": first, "b": last, "c": last},
		firstCommit: first, lastCommit: last,
	}
	stats := result{
		unique: 2, duplicates: 1,
		lastAppend: first.Truncate(time.Millisecond).Add(20 * time.Millisecond),
		latencies:  []time.Duration{15 * time.Millisecond, 10 * time.Millisecond},
	}
	got := summarizeDelivery(written, stats, walReport{})
	if got.Unique != 2 || got.Duplicates != 1 || got.Missing != 1 {
		t.Fatalf("incorrect delivery counts: %+v", got)
	}
	if got.LastCommitToAppendMS != 10 || got.EventsPerSecond != 100 {
		t.Fatalf("incorrect delivery window: %+v", got)
	}
	want := latencyReport{P50: 10, P95: 15, P99: 15}
	if got.Latency == nil || *got.Latency != want {
		t.Fatalf("latency = %v, want %v", got.Latency, want)
	}
}

func TestSummarizeNoDeliveries(t *testing.T) {
	t.Parallel()

	written := workload{commits: map[string]time.Time{"a": time.Unix(1, 0)}}
	got := summarizeDelivery(written, result{}, walReport{})
	if got.Missing != 1 || got.Latency != nil || got.EventsPerSecond != 0 {
		t.Fatalf("expected a missing event and no latency samples, got %+v", got)
	}
}
