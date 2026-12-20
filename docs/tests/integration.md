# Integration tests

```sh
make integration
```

Starts PostgreSQL with logical decoding on a dynamic loopback port.
A test publisher simulates Kafka ACKs and failures. Tests cover concurrent
migrations, row locks, retries, persisted ACK times, slot progress, restarts and metrics.

## Use an existing database

Set `GOBOX_TEST_DATABASE_URL` to a disposable database with logical decoding
and permission to create schemas, publications and slots.

```sh
go test -count=1 -tags=integration -run '^TestIntegration' ./...
```

Use `//go:build integration` and the `TestIntegration` prefix for new tests.
[PostgreSQL fixtures](../../outbox/internal/testpg) own schema setup and cleanup.
