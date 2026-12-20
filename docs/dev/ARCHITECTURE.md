# Architecture

GoBoX stores events in the application's PostgreSQL transaction and delivers
committed events through a separate process.

| Package | Responsibility |
| --- | --- |
| `gobox` | Compatibility API for the module root |
| `outbox` | Public event type, transactional writer, and outbox migrations |
| `outbox/cmd/gobox-relay` | Process entry point and delivery mode selection |
| `outbox/internal/relay` | Shared source and broker publication contracts |
| `outbox/internal/postgres` | Polling and logical replication adapters, SQL queries, and schema |
| `outbox/internal/kafka` | Kafka publication and topic routing |

The public package imports the generated SQL queries and embedded migrations.
The delivery packages can use `outbox.Event` as the shared record type.

## Delivery contract

The source calls the relay's delivery callback with committed events. A
successful callback means Kafka acknowledged the entire batch. Polling can then
mark its rows as published. Logical replication can advance the slot through
the transaction only after all of its events are acknowledged.

A restart between broker acknowledgement and source progress can replay events.
Both modes preserve the original event ID so consumers can recognize duplicates.
The PostgreSQL adapters own their respective progress. The Kafka adapter owns
the mapping from outbox events to Kafka records for both modes.

The relay command currently accepts `-mode=polling` or `-mode=replication`.
Each invocation owns one source. A source or broker error ends the process so a supervisor can restart it from the stored progress.

## Concurrency

Each source delivers one batch at a time. This bounds in-flight work and keeps
a broker acknowledgement tied to the source checkpoint. Replication continues
sending status updates with the previous checkpoint while a batch is in Kafka.

Polling can run multiple workers using `SKIP LOCKED`. Each holds its batch locks
until Kafka acknowledges it. Selection by creation time and random UUID can
reorder events for the same aggregate even with one worker. Concurrent
workers can also skip rows that are still locked.

The current replication reader buffers one whole transaction and waits for
its Kafka acknowledgement before reading the next one. A future version
could overlap WAL reading with Kafka writes
using a bounded queue and a single ordered publisher. With multiple publishers,
the slot checkpoint can advance only through the contiguous sequence of
acknowledged transactions. Otherwise a later acknowledgement can skip a failed
earlier transaction on restart. Partition-affine publishing and bounded
in-flight work would also be necessary to preserve per-aggregate order and
control replay after a failure.
