package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fr33dman/gobox/tests/internal/kafka"
	"github.com/fr33dman/gobox/tests/internal/setup"
	kafkago "github.com/segmentio/kafka-go"
)

const setupTimeout = 30 * time.Second

func prepareRun(ctx context.Context, cfg config, mode benchmarkCase, schema, topic string) (*setup.Environment, error) {
	ctx, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()

	setupConfig := setup.Config{
		DatabaseURL: cfg.dsn,
		Schema:      schema,
		Replication: mode.usesSlot(),
	}
	if mode.delivers() {
		setupConfig.Brokers = kafka.Addresses(cfg.brokers)
		setupConfig.Topics = []kafkago.TopicConfig{{
			Topic:             topic,
			NumPartitions:     cfg.partitions,
			ReplicationFactor: 1,
			ConfigEntries:     []kafkago.ConfigEntry{{ConfigName: "message.timestamp.type", ConfigValue: "LogAppendTime"}},
		}}
	}

	env, err := setup.Prepare(ctx, setupConfig)
	if err != nil {
		return nil, err
	}

	if err := env.Postgres.CheckCommitTimestamps(ctx); err != nil {
		env.Close()
		return nil, err
	}
	if mode.delivers() {
		if err := waitForTopic(ctx, env, topic, cfg.partitions); err != nil {
			env.Close()
			return nil, err
		}
	}

	return env, nil
}

// waitForTopic waits for each partition leader to answer before starting the workload.
func waitForTopic(ctx context.Context, env *setup.Environment, topic string, partitions int) error {
	for partition := range partitions {
		for {
			_, err := env.Kafka.EndOffset(ctx, topic, partition)
			if err == nil {
				break
			}
			if waitErr := waitUntil(ctx, time.Now().Add(checkpointDelay)); waitErr != nil {
				return fmt.Errorf("wait for Kafka topic %s partition %d: %w", topic, partition, errors.Join(err, waitErr))
			}
		}
	}

	return nil
}
