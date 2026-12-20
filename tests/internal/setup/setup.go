// Package setup prepares a database schema and Kafka topics for a test run.
package setup

import (
	"context"
	"errors"

	"github.com/fr33dman/gobox/tests/internal/kafka"
	"github.com/fr33dman/gobox/tests/internal/postgres"
	kafkago "github.com/segmentio/kafka-go"
)

type (
	// Config describes the resources to create on a disposable test stack.
	Config struct {
		DatabaseURL string
		Brokers     []string
		Schema      string
		Replication bool
		Topics      []kafkago.TopicConfig
	}

	// Environment holds clients for the prepared PostgreSQL schema and Kafka brokers.
	Environment struct {
		Postgres *postgres.Client
		Kafka    *kafka.Client
	}
)

// Prepare applies migrations, optionally creates a logical slot, and creates the requested topics.
func Prepare(ctx context.Context, cfg Config) (*Environment, error) {
	if len(cfg.Topics) > 0 && len(cfg.Brokers) == 0 {
		return nil, errors.New("creating test topics requires Kafka brokers")
	}

	db, err := postgres.New(ctx, cfg.DatabaseURL, cfg.Schema)
	if err != nil {
		return nil, err
	}
	if err := db.PrepareDatabase(ctx, cfg.Replication); err != nil {
		db.Close()
		return nil, err
	}

	broker := kafka.New(cfg.Brokers)
	for _, topic := range cfg.Topics {
		if err := broker.CreateTopic(ctx, topic); err != nil {
			db.Close()
			return nil, err
		}
	}

	return &Environment{Postgres: db, Kafka: broker}, nil
}

// Close releases client resources. The disposable stack owns the schema, slot, and topics.
func (e *Environment) Close() {
	e.Postgres.Close()
}
