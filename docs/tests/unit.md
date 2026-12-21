# Unit tests

```sh
make unit
```

Runs `go test ./...` without Docker. `make test` is an alias.
Covers the writer, embedded migrations, relay pipeline, Kafka records,
replication checkpoints, metrics and benchmark calculations.

Run one test with `go test ./outbox/internal/relay -run TestPipelineOverlapsStagesInOrder`.

## Benchmark reports

The [CSV export and dashboard](../bench/results.md) use Python 3 and Node.js tests.

```sh
python3 -m unittest discover -s tests/bench
node --test tests/bench/dashboard/data.test.js
```
