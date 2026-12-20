# Polling relay

## How it works

```mermaid
sequenceDiagram
    participant DB as PostgreSQL
    participant R as Poller
    participant P as Publisher
    participant W as Checkpoint writer
    R->>DB: BEGIN and lock pending rows
    R->>P: Batch and transaction handle
    P->>Kafka: Publish events
    Kafka-->>P: ACK
    P->>W: Receipts and transaction handle
    W->>DB: UPDATE published_at
    W-->>R: Report update result
    R->>DB: COMMIT
```

The [poller](../../outbox/internal/postgres/polling/poller.go) sends partial
batches immediately. It waits only after an empty read. Row locks remain
held while Kafka responds. A publish or update error rolls back the transaction.

## Concurrency and order

[Selection](../../outbox/internal/postgres/queries/lock_pending_events.sql)
uses `FOR UPDATE SKIP LOCKED` so workers can process different rows.
Ordering by `created_at, id` can reorder events with the same timestamp
because IDs are random. Workers can also skip older locked rows.

[Run polling](../usage/relay.md#polling) · [Shared pipeline](architecture.md)
