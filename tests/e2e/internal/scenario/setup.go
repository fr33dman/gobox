//go:build e2e

// Package scenario composes isolated E2E environments and relay lifetimes.
package scenario

import (
	"context"
	"os"
	"testing"

	"github.com/fr33dman/gobox/tests/e2e/internal/fixture"
	"github.com/fr33dman/gobox/tests/internal/kafka"
	"github.com/fr33dman/gobox/tests/internal/relay"
	"github.com/fr33dman/gobox/tests/internal/setup"
	kafkago "github.com/segmentio/kafka-go"
)

// Environment keeps prepared resources separate from the relay process.
// Tests can seed a backlog or adjust Relay before calling Start.
type Environment struct {
	*setup.Environment
	Relay  relay.Config
	Topics []string
}

const (
	// Polling selects row locking and SQL checkpoints.
	Polling = "polling"
	// Replication provisions a logical slot before the first write.
	Replication = "replication"

	pollingBatchSize = 10
)

// Prepare creates only the resources needed by this scenario.
func Prepare(ctx context.Context, t *testing.T, schema, mode string, events fixture.Events) *Environment {
	t.Helper()

	dsn := requiredEnv(t, "GOBOX_DATABASE_URL")
	brokers := requiredEnv(t, "GOBOX_KAFKA_BROKERS")
	binary := requiredEnv(t, "GOBOX_RELAY_BINARY")

	names := events.Topics(schema)
	topics := make([]kafkago.TopicConfig, len(names))
	for i, name := range names {
		topics[i] = kafkago.TopicConfig{Topic: name, NumPartitions: 1, ReplicationFactor: 1}
	}

	env, err := setup.Prepare(ctx, setup.Config{
		DatabaseURL: dsn,
		Brokers:     kafka.Addresses(brokers),
		Schema:      schema,
		Replication: mode == Replication,
		Topics:      topics,
	})
	if err != nil {
		t.Fatalf("prepare %s: %v", schema, err)
	}
	t.Cleanup(env.Close)

	cfg := relay.Config{
		Binary:      binary,
		Mode:        mode,
		Schema:      schema,
		DatabaseURL: dsn,
		Brokers:     brokers,
		BatchSize:   pollingBatchSize,
	}

	return &Environment{Environment: env, Relay: cfg, Topics: names}
}

// Start stops the relay before database cleanup and exposes unexpected exits through the context.
func (env *Environment) Start(ctx context.Context, t *testing.T) context.Context {
	t.Helper()

	process, err := relay.Start(ctx, env.Relay)
	if err != nil {
		t.Fatalf("start relay: %v", err)
	}
	t.Cleanup(func() {
		logs, err := process.Stop()
		if err != nil {
			t.Errorf("stop relay: %v", err)
		}
		if t.Failed() {
			t.Logf("relay logs:\n%s", logs)
		}
	})

	return process.Context()
}

func requiredEnv(t *testing.T, name string) string {
	t.Helper()

	value := os.Getenv(name)
	if value == "" {
		t.Fatalf("%s is required", name)
	}

	return value
}
