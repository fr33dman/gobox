// Package kafka contains the Kafka adapter for outbox delivery.
package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/outbox/internal/relay"
	kafkago "github.com/segmentio/kafka-go"
)

type (
	// Config controls broker addresses, topic routing and publication timeout.
	Config struct {
		Brokers     []string
		TopicPrefix string
		Timeout     time.Duration
	}

	// Publisher maps outbox events to Kafka records keyed by aggregate ID.
	Publisher struct {
		writer  *kafkago.Writer
		prefix  string
		timeout time.Duration
	}
)

// NewPublisher creates a synchronous Kafka publisher for either source.
func NewPublisher(cfg Config) *Publisher {
	return &Publisher{
		writer: &kafkago.Writer{
			Addr:         kafkago.TCP(cfg.Brokers...),
			Balancer:     &kafkago.Hash{},
			RequiredAcks: kafkago.RequireAll,
			// The publisher waits for acknowledgements before sending the next batch.
			// A zero timeout would add kafka-go's default wait to partial batches.
			BatchTimeout: time.Nanosecond,
			Completion:   recordAcknowledgements,
			MaxAttempts:  1,
			WriteTimeout: cfg.Timeout,
		},
		prefix:  cfg.TopicPrefix,
		timeout: cfg.Timeout,
	}
}

// Publish waits for acknowledgements for all records in the batch.
func (p *Publisher) Publish(ctx context.Context, events []outbox.Event) ([]relay.Receipt, error) {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	receipts := make([]relay.Receipt, len(events))
	messages := make([]kafkago.Message, len(events))
	for i, event := range events {
		receipts[i].ID = event.Id
		messages[i] = p.message(event, &receipts[i])
	}

	if err := p.writer.WriteMessages(ctx, messages...); err != nil {
		return nil, fmt.Errorf("write Kafka records: %w", err)
	}

	return receipts, nil
}

// Close waits for queued writes and releases the Kafka writer.
func (p *Publisher) Close() error {
	if err := p.writer.Close(); err != nil {
		return fmt.Errorf("close Kafka writer: %w", err)
	}
	return nil
}

func (p *Publisher) message(event outbox.Event, receipt *relay.Receipt) kafkago.Message {
	topic := event.AggregateType
	if p.prefix != "" {
		topic = p.prefix + "." + topic
	}

	// Encode the UUID directly into the Kafka header without a database driver.
	id := event.Id
	eventID := fmt.Appendf(nil, "%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])

	return kafkago.Message{
		WriterData: receipt,
		Topic:      topic,
		Key:        []byte(event.AggregateId),
		Value:      []byte(event.Payload),
		Time:       event.CreatedAt,
		Headers: []kafkago.Header{
			{Key: "id", Value: eventID},
			{Key: "type", Value: []byte(event.EventType)},
			{Key: "headers", Value: []byte(event.Headers)},
		},
	}
}

// Kafka completes each partition batch independently. Synchronous WriteMessages
// waits for all callbacks on success. On timeout the caller discards the receipts.
func recordAcknowledgements(messages []kafkago.Message, err error) {
	if err != nil {
		return
	}
	at := time.Now()
	for _, message := range messages {
		message.WriterData.(*relay.Receipt).PublishedAt = at
	}
}
