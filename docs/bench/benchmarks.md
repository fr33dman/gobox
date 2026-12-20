# Benchmarks

[Run a benchmark](how-to-run.md) · [Read results](results.md)

Compare Kafka delivery latency and PostgreSQL cost at the same write rate.
Each case starts with a fresh database and logical WAL enabled.

| Mode | What runs |
| --- | --- |
| `write-only` | Writer, no slot |
| `write-slot` | Writer and an idle replication slot |
| `polling` | Writer, polling relay and Kafka |
| `replication` | Writer, logical replication relay and Kafka |

## Workloads

The pilot runs [six profiles](results.md#pilot) in all four modes with
three shuffled repeats. That gives 72 cases and about 72 minutes of writes,
plus setup, delivery and teardown.

The [full plan](../../tests/bench/plan.py) has five repeats and 5,760 cases
with about 96 hours of writes. Only applicable settings vary per mode.

| Setting | Values |
| --- | --- |
| Events/s | 100, 1,000, 5,000 |
| Events/transaction | 1, 10, 50, 500 |
| Payload bytes | 256, 4,096, 65,536 |
| Kafka partitions | 1, 4, 16 |
| Polling batch | 100, 500, 2,000 |
| Polling interval (ms) | 1, 25, 250 |

## Checkpoint tuning experiment

Use 500 rows and 100 ms as the replication baseline. At 5,000 events/s,
both limits can trigger together. Vary each separately, then both.
Compare COMMIT p99, CPU, WAL, checkpoint delay and replay after restart.
Record actual flush sizes and triggers to identify the limiting setting.
