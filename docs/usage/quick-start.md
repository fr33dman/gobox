# Quick start

Use Go 1.27 or later and PostgreSQL. Add GoBoX to your application.

```sh
go get github.com/fr33dman/gobox
```

## Create the outbox

> [!WARNING]
> **The migration image tag must match the exact GoBoX version in your application.**
> The pod runs the SQL embedded in its image. A different tag can apply the wrong schema.
> Check the version with `go list -m github.com/fr33dman/gobox` in your application module.

Choose one migration path before writing events.

- [Go](../../examples/migrate-go/README.md) calls `gobox.MigrateOutboxTable` with a `*sql.DB`.
- [Kubernetes Job](../../examples/migrate-kubernetes/README.md#job) runs once per release.
- [Init container](../../examples/migrate-kubernetes/README.md#init-container) runs before each application pod starts.

Both Kubernetes variants run `/app/gobox-migrate` with `GOBOX_DATABASE_URL`.
Set `GOBOX_GOOSE_TABLE_NAME` to override `goose_db_version_outbox`.
Use a direct PostgreSQL connection or session pooling for migrations.

For a dedicated schema, create it before migration. Set it first in
`search_path` for migrations and writes. Pass its name to the relay with `-schema`.
For [logical replication](../../examples/replication/README.md), create the slot **before the first write**.

## Save an event

Pass the same `pgx.Tx` you used to insert the document to `NewOutbox`.
Return the error from the transaction callback to roll back both writes.

```go
_, err := gobox.NewOutbox(tx).Produce(ctx, gobox.Event{
	AggregateType: "documents",
	AggregateId:   "doc-42",
	EventType:     "document.created",
	Payload:       `{"id":"doc-42"}`,
	Headers:       `{"trace_id":"abc-123"}`,
	DedupKey:      "document.created:doc-42",
})
return err
```

An empty `DedupKey` becomes SQL NULL. Nonempty keys are unique across the table.
See the [runnable example](../../examples/outbox/README.md).

## Start the relay

Create the Kafka topic `documents` and deploy either
[polling](../../examples/polling/README.md) or [logical replication](../../examples/replication/README.md).

See [local startup, options and metrics](relay.md).
