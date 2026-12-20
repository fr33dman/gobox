# End-to-end tests

```sh
make e2e
```

Builds the relay and [test runner](../../tests/e2e) and starts PostgreSQL
and Kafka. Both modes verify rollback, Kafka record contents, duplicate
detection, persisted progress and the Prometheus endpoint.

## Add a scenario

Use `//go:build e2e`. Load [fixtures](../../tests/e2e/internal/fixture)
and call [`scenario.Prepare`](../../tests/e2e/internal/scenario/setup.go)
with a unique schema. Seed any backlog before `env.Start`.
Capture `env.AfterCommit` after writing and wait for the checkpoint before
checking final offsets. Cleanup stops the relay and closes the clients.
