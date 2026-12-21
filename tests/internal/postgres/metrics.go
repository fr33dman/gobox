package postgres

import (
	"context"
	"fmt"
)

// DatabaseStats holds cumulative counters for the connected PostgreSQL database.
// Time counters returned by PostgreSQL are in milliseconds.
type DatabaseStats struct {
	Commits    int64   `json:"commits"`
	Inserts    int64   `json:"rows_inserted"`
	Updates    int64   `json:"rows_updated"`
	BlocksRead int64   `json:"blocks_read"`
	BlocksHit  int64   `json:"blocks_hit"`
	ActiveMS   float64 `json:"active_ms"`
	ReadMS     float64 `json:"read_ms"`
	WriteMS    float64 `json:"write_ms"`
}

// DatabaseStats reads PostgreSQL activity and I/O counters without resetting them.
func (c *Client) DatabaseStats(ctx context.Context) (DatabaseStats, error) {
	// Read on the same connection that requests the flush so its local counters
	// are visible in the snapshot. Other sessions publish their counters independently.
	conn, err := c.pool.Acquire(ctx)
	if err != nil {
		return DatabaseStats{}, err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "SELECT pg_stat_force_next_flush()"); err != nil {
		return DatabaseStats{}, fmt.Errorf("flush PostgreSQL database statistics: %w", err)
	}

	var stats DatabaseStats
	err = conn.QueryRow(ctx, `
		SELECT xact_commit, tup_inserted, tup_updated, blks_read, blks_hit,
		       active_time, blk_read_time, blk_write_time
		FROM pg_stat_database
		WHERE datname = current_database()`).Scan(
		&stats.Commits, &stats.Inserts, &stats.Updates, &stats.BlocksRead, &stats.BlocksHit,
		&stats.ActiveMS, &stats.ReadMS, &stats.WriteMS,
	)
	if err != nil {
		return DatabaseStats{}, fmt.Errorf("read PostgreSQL database statistics: %w", err)
	}

	return stats, nil
}

// Since calculates deltas over a benchmark window using two cumulative snapshots.
func (s DatabaseStats) Since(before DatabaseStats) DatabaseStats {
	return DatabaseStats{
		Commits: s.Commits - before.Commits, Inserts: s.Inserts - before.Inserts,
		Updates: s.Updates - before.Updates, BlocksRead: s.BlocksRead - before.BlocksRead,
		BlocksHit: s.BlocksHit - before.BlocksHit, ActiveMS: s.ActiveMS - before.ActiveMS,
		ReadMS: s.ReadMS - before.ReadMS, WriteMS: s.WriteMS - before.WriteMS,
	}
}
