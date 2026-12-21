# Logical replication relay

## How it works

```mermaid
sequenceDiagram
    participant DB as PostgreSQL
    participant R as WAL reader
    participant P as Publisher
    participant W as Checkpoint writer
    DB->>R: Committed inserts
    R->>P: Events and transaction end LSN
    P->>Kafka: Publish events
    Kafka-->>P: ACK
    P->>W: Receipts and LSN
    W->>DB: Commit published_at updates
    W-->>R: Durable LSN
    R->>DB: Replication feedback
```

One [reader](../../outbox/internal/postgres/replication/reader.go) owns the
slot and validates the publication. It buffers a transaction through COMMIT
and can decode the next while Kafka acknowledges the previous one.
Memory use grows with transaction size.

## Checkpoints

The [writer](../../outbox/internal/postgres/replication/checkpoint.go) uses a
separate SQL connection. It flushes at 500 rows, every 100 ms and on shutdown.
Only the last chunk of a transaction can advance its LSN. A missing row stops
delivery. Retain rows until the slot has passed them.

Between transactions, the [reader](../../outbox/internal/postgres/replication/stream.go)
queues primary keepalive positions behind earlier events. This lets the slot
advance over unrelated WAL. Feedback reports only durable progress.
Long transactions can still hold back `restart_lsn`.

[Run replication](../usage/relay.md#logical-replication) · [Shared pipeline](architecture.md)
