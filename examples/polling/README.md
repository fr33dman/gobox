# Polling relay

[Migrate the outbox](../migrate-go/README.md). The polling relay locks pending rows,
including those written before startup. Grant the relay login access in `app`.

```sql
GRANT CONNECT ON DATABASE app TO gobox_relay;
GRANT USAGE ON SCHEMA public TO gobox_relay;
GRANT SELECT, UPDATE (published_at) ON public.outbox TO gobox_relay;
```

Create the Kafka topic `documents` and allow the relay to publish to it.
Set the image tag, database URL and Kafka brokers in the [Deployment](deployment.yaml).

```sh
kubectl apply -f examples/polling/deployment.yaml
```
