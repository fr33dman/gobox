# Benchmark results

Open `dashboard.html` in the printed `artifacts/bench/run-*` or
`artifacts/bench/pilot-*` directory. It works offline. Select a profile
to compare modes, then inspect individual repeats and failed cases.

## Pilot

Medians of per-run COMMIT-to-Kafka p99 in milliseconds. This pilot measured
the relay **before the pipeline refactor** with a 500-row polling batch
and a 25 ms idle delay. PostgreSQL 18.1 and Kafka 4.1.1 ran in Docker.

| Events/s | Events/transaction | Bytes | Partitions | Polling | Replication |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 1 | 256 | 1 | 31 | 7 |
| 100 | 10 | 65,536 | 4 | 31 | 6 |
| 1,000 | 1 | 256 | 4 | 27 | 1 |
| 1,000 | 50 | 256 | 4 | 28 | 4 |
| 5,000 | 50 | 256 | 4 | 28 | 3 |
| 5,000 | 500 | 4,096 | 16 | 39 | 19 |

71 of 72 cases succeeded. Polling at 1,000 single-event transactions/s
has two samples. One Kafka timestamp preceded its PostgreSQL commit.
Other builds and tests shared the host during part of the pilot.

## Reading the charts

- `ok` means at least 95% of target input rate. Charts exclude `underfed`
  and `failed` cases. Empty fields mean unavailable data.
- COMMIT measures the writer's client call. Delivery ends at Kafka
  `LogAppendTime` with millisecond resolution. Keep both clocks synchronized.
- CPU measures the PostgreSQL container in cores. Database counters can
  lag. WAL uses decimal MB per 1,000 events during the write window.
- One paced writer generates repeated bytes. Achieved rate measures the
  offered workload. Use a saturation test to estimate capacity.

## Exports

[CSV definitions](../../tests/bench/summary.py) fix the UTF-8 header and
field order. Each row represents one `repeat` and `order` pair.

| File | Contents |
| --- | --- |
| `summary.csv` | v1 workload, status, report path, actual rate, p99s, duplicates, missing events and WAL bytes |
| `summary-v2.csv` | v1 plus COMMIT p50/p95, CPU, retained WAL, transaction, row, block and I/O counters |
| `results.json`, `report.html` | Detailed single-run measurements across modes |

Rebuild the dashboard from either CSV version. Use v2 for PostgreSQL charts.

```sh
make bench-dashboard CSV=artifacts/bench/pilot-XXXXXXXX/summary-v2.csv
```

Rebuild a single run from its per-mode JSON files with
`python3 tests/bench/report.py artifacts/bench/run-XXXXXXXX`.
