# Run a benchmark

Run from the repository root with Bash, Docker Compose v2 and Python 3.
The [launcher](../../scripts/bench/start.sh) removes each case's containers
and volumes on exit.

## Single run

```sh
make bench
```

Runs [all four modes](benchmarks.md) with 5,000 events at 1,000 events/s,
50 events per transaction, 256-byte payloads and four Kafka partitions.
Polling uses 500 rows and a 25 ms idle delay.

```sh
make bench BENCH_MODES='write-only polling' BENCH_ARGS='-events=20000 -rate=2000'
make bench BENCH_ARGS='-mode=both -batch=10 -payload-bytes=4096 -partitions=4'
make bench BENCH_ARGS='-mode=polling -relay-batch=100 -poll-interval=1ms'
```

`-mode=both` selects polling and replication. `-mode=` overrides `BENCH_MODES`.
`-batch` controls writer transactions. `-relay-batch` controls polling.
Set `BENCH_REPORT_ROOT` to change the single-run output directory.

## Pilot

```sh
python3 tests/bench/pilot.py --dry-run
make bench-pilot
```

The first command previews the cases. The second runs them and prints the
[dashboard](results.md) path. Refresh the page after each case.

Resume with the same source, Git revision and plan. Completed cases are
reused and failed cases are retried.

```sh
python3 tests/bench/pilot.py --resume artifacts/bench/pilot-XXXXXXXX
```

## Export a plan

These commands only write CSV. The full matrix has no automated runner.

```sh
python3 tests/bench/plan.py pilot --seed 42 > pilot.csv
python3 tests/bench/plan.py full --seed 42 > full.csv
```
