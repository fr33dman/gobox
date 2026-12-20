package postgres

import (
	"context"
	"fmt"
)

// ContainerCPUTime reads the PostgreSQL container's cumulative CPU usage on cgroup v2.
// The bool is false when the cgroup counter is unavailable.
func (c *Client) ContainerCPUTime(ctx context.Context) (int64, bool, error) {
	var microseconds int64
	var available bool
	err := c.pool.QueryRow(ctx, `
		SELECT COALESCE(usage, 0), usage IS NOT NULL
		FROM (
			SELECT substring(pg_read_file('/sys/fs/cgroup/cpu.stat', 0, 4096, true)
			                 FROM 'usage_usec ([0-9]+)')::bigint AS usage
		) AS cpu`).Scan(&microseconds, &available)
	if err != nil {
		return 0, false, fmt.Errorf("read PostgreSQL container CPU counter: %w", err)
	}

	return microseconds, available, nil
}
