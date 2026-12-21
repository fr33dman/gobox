# Logical replication relay

[Migrate the outbox](../migrate-go/README.md), set `wal_level=logical` and allow
SQL and logical replication connections to `app`. Use a dedicated login.
`REPLICATION` is a cluster-wide privilege.

```sql
ALTER ROLE gobox_relay WITH REPLICATION;
GRANT CONNECT ON DATABASE app TO gobox_relay;
GRANT USAGE ON SCHEMA public TO gobox_relay;
GRANT SELECT (id, created_at, published_at), UPDATE (published_at) ON public.outbox TO gobox_relay;
```

Create the publication and slot manually **before the first write**.
Run each statement once as an administrator in its own transaction.
Earlier rows need a separate backfill.

```sql
CREATE PUBLICATION gobox FOR TABLE public.outbox WITH (publish = 'insert');
SELECT * FROM pg_create_logical_replication_slot('gobox', 'pgoutput');
```

Create the Kafka topic `documents` and allow the relay to publish to it.
Set the image tag, database URL and Kafka brokers in the [Deployment](deployment.yaml).
Keep one replica and `Recreate`. Only one connection can consume the slot at a time.

```sh
kubectl apply -f examples/replication/deployment.yaml
```

The slot can retain WAL while the pod is stopped. Monitor PostgreSQL disk usage.
