// Command bench compares polling and logical replication against the same outbox workload.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, readConfig())
	stop()
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg config) error {
	if err := cfg.validate(); err != nil {
		return err
	}

	modes := []string{cfg.mode}
	if cfg.mode == "both" {
		modes = []string{"polling", "replication"}
	}

	_, _ = fmt.Fprintf(cfg.console(), "events=%d target_events/s=%d transaction_batch=%d partitions=%d "+
		"payload_bytes=%d polling_batch=%d poll_interval=%s\n",
		cfg.events, cfg.rate, cfg.batch, cfg.partitions, cfg.payload, cfg.relayBatch, cfg.pollInterval)

	for _, mode := range modes {
		if err := runMode(ctx, cfg, benchmarkCase(mode)); err != nil {
			return fmt.Errorf("%s: %w", mode, err)
		}
	}

	return nil
}
