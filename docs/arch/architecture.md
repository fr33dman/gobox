# Architecture

## Components

Project contains two separated parts:

### Writer

[Writer](../../outbox/outbox.go) inserts the event in the application's
pgx transaction. 

### Relay

The [relay](../../outbox/cmd/gobox-relay) runs independently.

| Source | Reads | Progress |
| --- | --- | --- |
| [Polling](polling-relay.md) | Unpublished rows, including backlog | `published_at` in the locking transaction |
| [Logical replication](replication-relay.md) | Committed inserts from a logical slot | Confirmed LSN after delivery updates commit |

## Delivery pipeline

```text
Reader  →  Batch  →  Publisher  →  Confirmation  →  Checkpoint writer
                         ↕                               ↓
                       Kafka                         PostgreSQL
```

The [pipeline](../../outbox/internal/relay/relay.go) runs three goroutines.
Unbuffered channels apply backpressure. The publisher forwards receipts
only after Kafka acknowledges the whole batch. The writer stores the first
persisted ACK time in `published_at`.

A crash between ACK and checkpoint can cause replay. Deduplicate on `id`.
Neither mode enforces `Seq` or ordering across Kafka partitions.

## Kafka record

| Field | Source |
| --- | --- |
| Topic | `AggregateType` or `<prefix>.<AggregateType>` |
| Key | `AggregateId` |
| Value | Stored `Payload` |
| Headers | `id` (UUID), `type` (event type), `headers` (stored metadata) |
| Producer timestamp | `created_at` |

The writer stores `Payload` and `Headers` as JSON strings. Decode the outer
string before parsing embedded JSON. See the [publisher](../../outbox/internal/kafka/publisher.go)
and [relay settings](../usage/relay.md).
