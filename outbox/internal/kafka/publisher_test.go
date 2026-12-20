package kafka

import (
	"errors"
	"testing"
	"time"

	"github.com/fr33dman/gobox/outbox"
	"github.com/fr33dman/gobox/outbox/internal/relay"
	kafkago "github.com/segmentio/kafka-go"
)

func TestRecordAcknowledgements(t *testing.T) {
	t.Parallel()

	receipts := make([]relay.Receipt, 3)
	messages := []kafkago.Message{
		{WriterData: &receipts[2]},
		{WriterData: &receipts[0]},
		{WriterData: &receipts[1]},
	}
	before := time.Now()
	recordAcknowledgements(messages[:2], nil)
	after := time.Now()
	recordAcknowledgements(messages[2:], errors.New("Kafka unavailable"))

	at := receipts[0].PublishedAt
	if at.Before(before) || at.After(after) || !at.Equal(receipts[2].PublishedAt) {
		t.Errorf("unexpected ACK times for successful partition: %v", receipts)
	}
	if !receipts[1].PublishedAt.IsZero() {
		t.Error("failed partition received a publication time")
	}
}

func TestMessagePreservesEventIdentity(t *testing.T) {
	t.Parallel()

	event := outbox.Event{
		Id:            [16]byte{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32, 0x10},
		AggregateType: "documents",
		AggregateId:   "doc-42",
		CreatedAt:     time.Unix(100, 0),
	}

	publisher := Publisher{prefix: "events"}
	receipt := relay.Receipt{ID: event.Id}
	message := publisher.message(event, &receipt)

	if message.Topic != "events.documents" || string(message.Key) != event.AggregateId {
		t.Fatalf("unexpected Kafka destination %s/%s", message.Topic, message.Key)
	}
	if !message.Time.Equal(event.CreatedAt) || message.WriterData != &receipt {
		t.Fatal("message lost its creation time or acknowledgement target")
	}

	for _, header := range message.Headers {
		if header.Key == "id" && string(header.Value) == "01234567-89ab-cdef-fedc-ba9876543210" {
			return
		}
	}

	t.Fatal("missing canonical event UUID")
}
