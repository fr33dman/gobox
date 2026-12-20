// Package kafka contains the Kafka adapter for outbox delivery.
package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/outbox/internal/relay"
	"github.com/jackc/pgx/v5/pgtype"
	kafkago "github.com/segmentio/kafka-go"
)

// Config controls broker addresses, topic routing and publication timeout.
type Config struct {
	Brokers     []string
	TopicPrefix string
	Timeout     time.Duration
}

// Publisher maps outbox events to Kafka records keyed by aggregate ID.
type Publisher struct {
	writer  *kafkago.Writer
	prefix  string
	timeout time.Duration
}

var _ relay.Publisher = (*Publisher)(nil)

// NewPublisher creates a synchronous Kafka publisher for either source.
func NewPublisher(cfg Config) *Publisher {
	return &Publisher{
		writer: &kafkago.Writer{
			Addr:         kafkago.TCP(cfg.Brokers...),
			Balancer:     &kafkago.Hash{},
			RequiredAcks: kafkago.RequireAll,
			// Each source waits for acknowledgements before sending the next batch.
			// A zero timeout would add kafka-go's default wait to partial batches.
			BatchTimeout: time.Nanosecond,
			MaxAttempts:  1,
			WriteTimeout: cfg.Timeout,
		},
		prefix:  cfg.TopicPrefix,
		timeout: cfg.Timeout,
	}
}

// Publish waits for acknowledgements for all records in the batch.
func (p *Publisher) Publish(ctx context.Context, events []outbox.Event) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	messages := make([]kafkago.Message, len(events))
	for i, event := range events {
		topic := event.AggregateType
		if p.prefix != "" {
			topic = p.prefix + "." + topic
		}
		id := pgtype.UUID{Bytes: event.Id, Valid: true}
		messages[i] = kafkago.Message{
			Topic: topic,
			Key:   []byte(event.AggregateId),
			Value: []byte(event.Payload),
			Time:  event.CreatedAt,
			Headers: []kafkago.Header{
				{Key: "id", Value: []byte(id.String())},
				{Key: "type", Value: []byte(event.EventType)},
				{Key: "headers", Value: []byte(event.Headers)},
			},
		}
	}

	if err := p.writer.WriteMessages(ctx, messages...); err != nil {
		return fmt.Errorf("write Kafka records: %w", err)
	}
	return nil
}

// Close waits for queued writes and releases the Kafka writer.
func (p *Publisher) Close() error {
	return p.writer.Close()
}
