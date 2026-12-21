// Package kafka provides Kafka operations shared by the test suites.
package kafka

import (
	"context"
	"fmt"
	"strings"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

// Client creates topics and reads partition records and offsets.
type Client struct {
	brokers []string
	client  *kafkago.Client
}

// Addresses splits a comma-separated list while preserving the broker order.
func Addresses(value string) []string {
	brokers := strings.Split(value, ",")
	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
	}

	return brokers
}

// New prepares a client for the supplied test brokers.
func New(brokers []string) *Client {
	return &Client{
		brokers: append([]string(nil), brokers...),
		client:  &kafkago.Client{Addr: kafkago.TCP(brokers...)},
	}
}

// CreateTopic applies the partition count, replication factor, and topic settings supplied by the scenario.
func (c *Client) CreateTopic(ctx context.Context, topic kafkago.TopicConfig) error {
	result, err := c.client.CreateTopics(ctx, &kafkago.CreateTopicsRequest{
		Topics: []kafkago.TopicConfig{topic},
	})
	if err != nil {
		return fmt.Errorf("create Kafka topic %s: %w", topic.Topic, err)
	}
	if err := result.Errors[topic.Topic]; err != nil {
		return fmt.Errorf("create Kafka topic %s: %w", topic.Topic, err)
	}
	return nil
}

// NewReader opens a partition reader without a consumer group. The caller closes it.
func (c *Client) NewReader(topic string, partition int, maxWait time.Duration) *kafkago.Reader {
	return kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:   c.brokers,
		Topic:     topic,
		Partition: partition,
		MaxWait:   maxWait,
	})
}

// EndOffset returns the next write offset for the requested partition.
func (c *Client) EndOffset(ctx context.Context, topic string, partition int) (int64, error) {
	result, err := c.client.ListOffsets(ctx, &kafkago.ListOffsetsRequest{
		Topics: map[string][]kafkago.OffsetRequest{
			topic: {kafkago.LastOffsetOf(partition)},
		},
	})
	if err != nil {
		return 0, fmt.Errorf("list offsets for %s/%d: %w", topic, partition, err)
	}
	for _, offset := range result.Topics[topic] {
		if offset.Partition == partition {
			if offset.Error != nil {
				return 0, fmt.Errorf("read end offset for %s/%d: %w", topic, partition, offset.Error)
			}
			return offset.LastOffset, nil
		}
	}

	return 0, fmt.Errorf("missing end offset for %s/%d", topic, partition)
}
