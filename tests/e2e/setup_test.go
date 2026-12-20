//go:build e2e

package e2e

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/tests/internal/relay"
	"github.com/fr33dman/gobox/tests/internal/setup"
	kafkago "github.com/segmentio/kafka-go"
)

const (
	testPartitionCount    = 1
	testReplicationFactor = 1
	pollingBatchSize      = 10
)

type deliverySetup struct {
	*setup.Environment
	relay  relay.Config
	topics []string
}

// prepareDelivery configures shared test infrastructure for the fixture and relay mode.
func prepareDelivery(ctx context.Context, t *testing.T, mode string, fixture []outbox.Event) deliverySetup {
	t.Helper()

	// Use a dedicated namespace for each relay mode.
	dsn := requiredEnv(t, "GOBOX_DATABASE_URL")
	brokers := requiredEnv(t, "GOBOX_KAFKA_BROKERS")
	binary := requiredEnv(t, "GOBOX_RELAY_BINARY")
	schema := testSchemaPrefix + mode

	// Derive one topic per aggregate type for the e2e scenario.
	topicNames := make(map[string]struct{})
	for _, event := range fixture {
		topicNames[schema+"."+event.AggregateType] = struct{}{}
	}
	topics := slices.Sorted(maps.Keys(topicNames))
	topicConfigs := make([]kafkago.TopicConfig, 0, len(topics))
	for _, topic := range topics {
		topicConfigs = append(topicConfigs, kafkago.TopicConfig{
			Topic: topic, NumPartitions: testPartitionCount, ReplicationFactor: testReplicationFactor,
		})
	}

	// Prepare the database and topics before the relay starts.
	brokerAddresses := strings.Split(brokers, ",")
	for i := range brokerAddresses {
		brokerAddresses[i] = strings.TrimSpace(brokerAddresses[i])
	}
	env, err := setup.Prepare(ctx, setup.Config{
		DatabaseURL: dsn, Brokers: brokerAddresses, Schema: schema,
		Replication: mode == replicationMode, Topics: topicConfigs,
	})
	requireOK(t, err)
	t.Cleanup(env.Close)

	return deliverySetup{
		Environment: env,
		topics:      topics,
		relay: relay.Config{
			Binary: binary, Mode: mode, Schema: schema, TopicPrefix: schema,
			Slot: schema, Publication: schema, DatabaseURL: dsn, Brokers: brokers,
			BatchSize: pollingBatchSize,
		},
	}
}
