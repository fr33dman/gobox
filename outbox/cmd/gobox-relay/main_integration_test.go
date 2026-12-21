//go:build integration

package main

import (
	"errors"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/fr33dman/gobox/outbox/internal/kafka"
)

func TestIntegrationOccupiedMetricsPortStopsStartup(t *testing.T) {
	var lc net.ListenConfig
	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()

	cfg := config{
		mode:        pollingMode,
		metricsAddr: listener.Addr().String(),
		dsn:         "postgres://localhost/test",
		kafka:       kafka.Config{Brokers: []string{"localhost:9092"}, Timeout: time.Second},
	}
	if err := run(t.Context(), cfg); !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("expected bind failure before polling, got %v", err)
	}
}
