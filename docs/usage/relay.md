# Kafka relay

[Migrate the outbox](quick-start.md#create-the-outbox) and create the Kafka topics.
Allow the relay to publish to them. Kafka connections use plaintext.

## Kubernetes

Choose [polling](../../examples/polling/README.md) or [logical replication](../../examples/replication/README.md)
per outbox. Each Deployment lists the environment variables and flags for its mode.
The relay needs no Kubernetes API access.

## Local startup

```sh
export GOBOX_DATABASE_URL='postgres://user:password@localhost:5432/app'
export GOBOX_KAFKA_BROKERS='localhost:9092'
```

## Polling

Apply the [polling grants](../../examples/polling/README.md).
From the repository root, start the [polling relay](../arch/polling-relay.md).
It picks up existing unpublished rows.

```sh
go run ./outbox/cmd/gobox-relay -mode=polling
```

## Logical replication

Follow the [replication setup](../../examples/replication/README.md)
**before the first write**. Use a dedicated insert-only publication without row filters.

```sh
go run ./outbox/cmd/gobox-relay -mode=replication -slot=gobox -publication=gobox
```

The [replication relay](../arch/replication-relay.md) starts from the slot.
Backfill earlier rows separately. When switching modes, stop the old relay
and reconcile pending IDs with the slot position to avoid gaps or replays.

## Options

| Flag | Default | Purpose |
| --- | --- | --- |
| `-mode` | `polling` | `polling` or `replication` |
| `-schema` | `public` | Schema containing `outbox` |
| `-topic-prefix` | empty | Prefix Kafka topics with `prefix.` |
| `-publish-timeout` | `10s` | Wait for Kafka acknowledgement per batch |
| `-batch-size` | `100` | Maximum rows per polling transaction |
| `-poll-interval` | `250ms` | Polling delay after an empty read |
| `-slot` | `gobox` | Existing logical slot |
| `-publication` | `gobox` | Existing publication |
| `-metrics-addr` | `:9090` | Prometheus listen address |

Restart the process after a delivery or checkpoint failure. Shutdown can
exceed `-publish-timeout` while Kafka finishes queued writes.

## Metrics

Every relay exposes `GET /metrics` on all interfaces. Restrict access to
monitoring clients. The endpoint has no authentication. A bind error stops startup.

```sh
curl -fsS "http://${RELAY_POD_IP}:9090/metrics"
```

All relay metrics use the `gobox_relay_` prefix and a `mode` label.

| Suffix | Meaning |
| --- | --- |
| `published_events_total` | Events in successful publishes, including replays |
| `publish_errors_total` | Failed publish calls |
| `publish_duration_seconds` | Time to acknowledgement or failure, histogram |
| `in_flight_events` | Events awaiting acknowledgement |
| `last_publish_timestamp_seconds` | Last successful publish, Unix time |
| `backlog_events` | Rows with NULL `published_at`, shared across workers |
| `oldest_pending_age_seconds` | Age of the oldest pending row |
| `replication_lag_bytes` | WAL since the confirmed flush LSN |
| `retained_wal_bytes` | WAL since the restart LSN |
| `database_scrape_success` | Zero if the database query failed or timed out after 2 s |

WAL metrics apply only to replication and include unrelated writes.
A failed scrape omits database values. Monitor Prometheus `up` as well.
