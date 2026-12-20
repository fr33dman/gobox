# GoBoX

GoBoX stores events in the same PostgreSQL transaction as domain data.
A standalone Go relay delivers committed events to Kafka by polling pending
rows or consuming a logical replication slot. Both modes use the same Kafka
publisher. Consumers must handle repeated event IDs.

Applications can keep importing `github.com/fr33dman/gobox` or use
`github.com/fr33dman/gobox/outbox` directly. The latter calls the migration
settings `Configuration`. Generated SQL queries are internal to the writer.

## Example

```go
package example

import (
	"context"

	"github.com/fr33dman/gobox"
	"github.com/jackc/pgx/v5"
)

func produceEvent(ctx context.Context, tx pgx.Tx) error {
	outbox := gobox.NewOutbox(tx)

	_, err := outbox.Produce(ctx, gobox.Event{
		AggregateType: "documents",
		AggregateId:   "doc-42",
		EventType:     "document.created",
		Payload:       `{"id":"doc-42"}`,
		Headers:       `{"trace_id":"abc-123"}`,
		DedupKey:      "document.created:doc-42",
		Seq:           1,
	})
	return err
}
```

An empty `DedupKey` is stored as SQL NULL. Nonempty keys are unique across
the table. The writer encodes payload and headers as JSON strings, including
when the input string contains JSON. Consumers must decode this outer string.

## Migrations

Use the embedded migrations to create the outbox table:

```go
cfg := gobox.OutboxConfiguration{}
if err := cfg.LoadFromEnv(); err != nil {
	return err
}

return gobox.MigrateOutboxTable(ctx, db, cfg)
```

Environment variables:

- `GOBOX_GOOSE_TABLE_NAME` overrides the Goose migration table name.

## Standalone Kafka relay

Apply the embedded migrations before running the relay. Set
`GOBOX_DATABASE_URL` to a PostgreSQL connection string and
`GOBOX_KAFKA_BROKERS` to a comma-separated list of Kafka broker addresses.
The relay connects to Kafka using plaintext. Create the destination topics
before the test.

```sh
go run ./outbox/cmd/gobox-relay -mode=polling -topic-prefix=polling
```

Polling publishes each nonempty selection immediately, including partial
batches, and checks for more rows after acknowledgement. It waits only when
a query finds no available rows. Tune the idle interval with `-poll-interval` and the maximum batch size with
`-batch-size`. The default schema is `public` and can be set with `-schema`.

For replication, enable logical decoding on PostgreSQL. With a role that can
create a publication and a logical replication slot, run these statements
after migrating the database and before writing the workload.

```sql
CREATE PUBLICATION gobox FOR TABLE public.outbox WITH (publish = 'insert');
SELECT * FROM pg_create_logical_replication_slot('gobox', 'pgoutput');
```

Run the relay with a connection role that can use logical replication.

```sh
go run ./outbox/cmd/gobox-relay -mode=replication -slot=gobox -publication=gobox -topic-prefix=replication
```

The reader checks that the publication includes inserts for the configured
schema and table before starting. Use a dedicated slot and publication without
row filters. The slot starts at its creation point. Existing rows require a separate backfill.
Each mode keeps its own progress, so switching an existing deployment can cause
duplicates or leave a gap if the slot starts after the last published event.
For comparison, use separate runs with the same input and create the slot
before inserting any test events. Monitor retained WAL while a slot exists.

Both modes preserve the stored payload and headers as UTF-8 bytes, send the
aggregate ID as the Kafka key, and put the event UUID in the `id` header.
The topic is the aggregate type, optionally preceded by `-topic-prefix`
and a dot. Delivery is at least once within each source's starting scope.
If publication or checkpointing fails, the relay exits and can be restarted.
Tune how long the relay waits for acknowledgements with `-publish-timeout`.
Shutdown can take longer while the Kafka writer finishes pending requests.

Kafka preserves the order of records within a partition. Polling selects by
`created_at, id`, which can reorder events within one transaction and across
concurrent transactions. The replication reader emits transactions in WAL
commit order. Neither mode enforces the application's `Seq` field.

Run the PostgreSQL retry regression test against a disposable database with
logical decoding enabled using `GOBOX_TEST_DATABASE_URL` and
`go test ./outbox/internal/postgres -run TestSourcesResumeAfterFailedDelivery -v`.

## End-to-end tests

Run `make e2e` with Docker Compose. It builds the test runner and
`gobox-relay`, starts a temporary PostgreSQL and Kafka stack, and removes
the stack and its volumes at the end. In both relay modes, it writes the
embedded fixture through the public outbox API and compares the events read
from Kafka with that fixture. It also checks that all rolled-back events are absent.

## System benchmark

See the [comparison plan and decision report](docs/benchmarks.md) for
the proposed workloads, limits and failure tests. Preview the matrix with
`python3 tests/bench/plan.py pilot` or `python3 tests/bench/plan.py full`.
Both commands only write CSV to stdout.

Run `make bench` to compare four cases with the same write workload. Each
case starts a fresh PostgreSQL container with logical decoding enabled.

| Case | Slot | Relay | Kafka |
| --- | --- | --- | --- |
| `write-only` | None | None | Off |
| `write-slot` | Idle logical slot | None | Off |
| `polling` | None | Polling | On |
| `replication` | Consumed logical slot | Replication | On |

The default writes 5,000 events at a target rate of 1,000 events per second
in transactions of 50 events.

```sh
make bench BENCH_ARGS='-events=20000 -rate=2000 -batch=100 -partitions=4'
make bench BENCH_MODES='write-only polling' BENCH_ARGS='-events=20000 -rate=2000'
```

The benchmark's polling relay defaults to 500 rows per batch and a 25 ms
wait after an empty read. Override these with `-relay-batch` and
`-poll-interval`. The `-batch` flag controls the writer's transaction size.

```sh
make bench BENCH_ARGS='-mode=polling -relay-batch=500 -poll-interval=25ms'
```

`make bench` also saves a standalone HTML dashboard, combined `results.json`,
and one JSON file per case under `artifacts/bench/run-*`. The Make target uses
Python 3 to render the dashboard. Open `report.html` directly in a browser.
Use `BENCH_REPORT_ROOT` to choose another output directory. To regenerate an
existing report without rerunning the benchmark, use
`python3 tests/bench/report.py artifacts/bench/run-XXXXXXXX`.

All cases report p50, p95 and p99 for the client-observed `COMMIT` call and
for the whole PostgreSQL transaction from `BEGIN` through `COMMIT`. They
also report actual write rate, PostgreSQL database activity and block I/O
deltas during the write window, WAL generated, and WAL retained by a slot
where applicable. PostgreSQL cumulative activity counters can lag the end of
the window. On cgroup v2, Compose also reports PostgreSQL container CPU time
and average CPU cores between the two cgroup samples surrounding the writes. Database active time is
a cumulative session metric and can include waits.

The delivery cases also report unique, duplicate and missing records, delivery
rate, and p50/p95/p99 from PostgreSQL commit to the Kafka leader's log append.
The runner creates topics with `message.timestamp.type=LogAppendTime` and
consumes after the relay drains. The delivery rate uses the interval from
the first commit to the last unique append. WAL after drain includes activity
since the start of the write window.

The workload uses one paced writer and looks up the server commit timestamp
once per transaction in every case. To run against a separate disposable stack,
provide `GOBOX_DATABASE_URL` to `go run ./tests/bench -mode=write-only` or
`-mode=write-slot`. Delivery modes also need `GOBOX_KAFKA_BROKERS` and
`GOBOX_RELAY_BINARY`. Enable logical decoding, commit timestamp tracking, and
I/O timing to match the Compose configuration. Keep PostgreSQL and Kafka
clocks synchronized for delivery latency. A direct run leaves its generated
resources on the supplied stack.
