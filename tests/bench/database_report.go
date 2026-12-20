package main

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/fr33dman/gobox/tests/internal/postgres"
)

type (
	databaseSnapshot struct {
		stats        postgres.DatabaseStats
		cpuSampledAt time.Time
		cpuMicros    int64
		cpuAvailable bool
	}

	databaseReport struct {
		Stats        postgres.DatabaseStats `json:"stats"`
		CPUSeconds   *float64               `json:"cpu_seconds,omitempty"`
		MeanCPUCores *float64               `json:"mean_cpu_cores,omitempty"`
		WAL          walReport              `json:"wal"`
	}

	walReport struct {
		GeneratedBytes int64  `json:"generated_bytes"`
		RetainedBytes  *int64 `json:"slot_retained_bytes,omitempty"`
	}
)

func readDatabaseSnapshot(ctx context.Context, db *postgres.Client, containerCPU bool) (databaseSnapshot, error) {
	stats, err := db.DatabaseStats(ctx)
	if err != nil {
		return databaseSnapshot{}, err
	}
	snapshot := databaseSnapshot{stats: stats}
	if containerCPU {
		snapshot.cpuMicros, snapshot.cpuAvailable, err = db.ContainerCPUTime(ctx)
		snapshot.cpuSampledAt = time.Now()
		if err != nil {
			return databaseSnapshot{}, err
		}
	}

	return snapshot, nil
}

func measureDatabase(ctx context.Context, db *postgres.Client, mode benchmarkCase,
	written workload, before databaseSnapshot, containerCPU bool,
) (databaseReport, error) {
	after, err := readDatabaseSnapshot(ctx, db, containerCPU)
	if err != nil {
		return databaseReport{}, err
	}
	report := databaseReport{Stats: after.stats.Since(before.stats)}
	if before.cpuAvailable && after.cpuAvailable {
		cpuSeconds := float64(after.cpuMicros-before.cpuMicros) / float64(time.Second.Microseconds())
		meanCores := cpuSeconds / after.cpuSampledAt.Sub(before.cpuSampledAt).Seconds()
		report.CPUSeconds = &cpuSeconds
		report.MeanCPUCores = &meanCores
	}
	report.WAL, err = measureWAL(ctx, db, mode, written.initialWAL)

	return report, err
}

func measureWAL(ctx context.Context, db *postgres.Client, mode benchmarkCase, initialWAL string) (walReport, error) {
	generated, err := db.WALBytesSince(ctx, initialWAL)
	if err != nil {
		return walReport{}, err
	}
	report := walReport{GeneratedBytes: generated}
	if mode.usesSlot() {
		retained, err := db.RetainedWALBytes(ctx)
		if err != nil {
			return walReport{}, err
		}
		report.RetainedBytes = &retained
	}

	return report, nil
}

func printDatabaseReport(out io.Writer, report databaseReport, containerCPU bool) {
	stats := report.Stats
	_, _ = fmt.Fprintf(out, "  postgres_during_write commits=%d rows_inserted=%d rows_updated=%d blocks_read=%d "+
		"blocks_hit=%d active_ms=%.3f read_ms=%.3f write_ms=%.3f\n",
		stats.Commits, stats.Inserts, stats.Updates, stats.BlocksRead, stats.BlocksHit, stats.ActiveMS, stats.ReadMS, stats.WriteMS)
	if report.CPUSeconds != nil {
		_, _ = fmt.Fprintf(out, "  postgres_container_cpu time=%.3fs mean_cores=%.3f\n", *report.CPUSeconds, *report.MeanCPUCores)
	} else if containerCPU {
		_, _ = fmt.Fprintln(out, "  postgres_container_cpu unavailable (requires cgroup v2)")
	}
	printWALReport(out, "after_write", report.WAL)
}

func printWALReport(out io.Writer, phase string, report walReport) {
	_, _ = fmt.Fprintf(out, "  wal_%s generated_bytes=%d", phase, report.GeneratedBytes)
	if report.RetainedBytes != nil {
		_, _ = fmt.Fprintf(out, " slot_retained_bytes=%d", *report.RetainedBytes)
	}
	_, _ = fmt.Fprintln(out)
}
