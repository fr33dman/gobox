# PostgreSQL outbox delivery to Kafka

**Status** Proposed experiment and decision report. No benchmark results yet.

For each workload, which relay meets the delivery deadline without slowing the
application beyond its budget, and how does it recover after an outage?
Record the service's peak events/s, typical transaction size, payload distribution,
p99 latency limit, allowed commit regression, ordering requirement, recovery
deadline and available WAL disk before choosing a production default.
The values below are proposed test inputs, not production requirements.

## What the code predicts

| Workload or constraint | Candidate to evaluate first | Reason and disqualifier |
| --- | --- | --- |
| Existing backlog or no permission to operate logical slots | Polling | Reads all pending rows. Check the age of the oldest unpublished row, including rows that predate rollout. |
| Sparse writes and a tight delivery deadline | Replication | Avoids waiting for an idle poll. Requires a slot created before the first write, WAL monitoring and a recovery plan. |
| Many tiny transactions | Both | Polling can combine commits. The current reader waits for Kafka once per WAL transaction. Test the crossover against the idle delay and database update cost. |
| Heavy OLTP writes | Both | Polling adds locks, updates and dead tuples. Decoding adds CPU and can retain WAL. Compare application p99 against both controls. |
| Large transactions or slow Kafka | Both with limits | Replication buffers a whole transaction. Polling bounds the row count but holds locks during publication. Reject configurations exceeding memory, disk or recovery budgets. |
| Strict per-key business sequence | Neither guarantees this alone | Polling can reorder equal timestamps by random UUID. Replication follows commit order, which may differ from business sequence. Both can replay. Require a sequencing and idempotency strategy. |

Both modes publish the same stored bytes and key, use all in-sync acknowledgements,
one attempt and a 1 ns Kafka batch timeout. They deliver at least once within the
configured starting scope. The acknowledgement and database checkpoint are
separate operations. A crash between them can duplicate a record. Use the event
UUID to detect duplicates. A unique producer deduplication key solves a different
problem and does not prevent replay.

## Workload matrix

[plan.py](../tests/bench/plan.py) only writes CSV. Each row describes one
isolated case. Save the seed, CSV and revision alongside the reports.

```sh
python3 tests/bench/plan.py pilot --seed 42 > /tmp/gobox-pilot.csv
python3 tests/bench/plan.py full --seed 42 > /tmp/gobox-full.csv
```

Use the mode as the single `BENCH_MODES` value. Map the numeric columns to
`-rate`, `-batch`, `-payload-bytes`, `-partitions`, `-relay-batch`,
`-poll-interval` (append `ms`) and `-events` in `BENCH_ARGS`. Omit blank
columns. Retain a distinct output directory per repeat and order. A report
contains only one result per mode. Never overwrite repeats or merge mismatched
workloads into one dashboard.

### Pilot

Each row runs with write-only, write-slot, polling and replication. Use one
writer, one relay, polling limit 500 and idle delay 25 ms. Three shuffled
repeats give 72 cases, about 72 minutes of offered load plus setup, drain,
verification and teardown. Use the pilot for calibration and feasibility.

| Purpose | Events/s | Events/commit | Payload bytes | Partitions | Events |
| --- | ---: | ---: | ---: | ---: | ---: |
| Idle wakeup | 10 | 1 | 256 | 1 | 600 |
| Small commits | 1,000 | 1 | 256 | 4 | 60,000 |
| Current benchmark profile | 1,000 | 50 | 256 | 4 | 60,000 |
| Higher rate | 5,000 | 50 | 256 | 4 | 300,000 |
| Large committed batches | 5,000 | 500 | 4,096 | 16 | 300,000 |
| Large payload | 100 | 10 | 65,536 | 4 | 6,000 |

The relay CLI defaults to 100 rows and 250 ms. Include this pair in the full
comparison. Keep the benchmark default and the deployment default labeled.

### Full grid for the current runner

Cross the following dimensions. Five independently shuffled repeats give
5,760 runs and roughly 96 hours of scheduled writes before overhead. This is a
coverage inventory. Decide whether to run all of it after calibration.

| Dimension | Values | Scope |
| --- | --- | --- |
| Target events/s | 100, 1,000, 5,000 | All |
| Events per database transaction | 1, 10, 50, 500 | All |
| Payload bytes before JSON encoding | 256, 4,096, 65,536 | All |
| Kafka partitions | 1, 4, 16 | Delivery only |
| Maximum selected rows | 100, 500, 2,000 | Polling only |
| Idle delay in ms | 1, 25, 250 | Polling only |

Per repeat there are 36 write-only, 36 write-slot, 108 replication and
972 polling cases. Reuse the matching controls within each repeat. Compare
delivery modes at equal partition count. Varying a polling flag cannot create
another replication observation. For the largest case, 300,000 payloads
alone represent 19.66 GB before storage overhead. Check disk, memory and
timeouts before each group. Mark unsafe or infeasible cells explicitly.

All cases use logical WAL. Write-only has no slot. Write-slot adds an idle
slot and publication. Compare write-slot with write-only for slot retention,
polling with write-only for polling overhead, replication with write-slot
for active decoding and publication, and both delivery modes with write-only
for total impact. To isolate the cost of enabling logical WAL itself, add a
separate write-only control with replica WAL on the same hardware.

## Protocol and validity

1. Pass functional tests first. Save the commit and working tree diff, Go and
   image versions, client settings, CPU and memory limits, disk, network,
   database parameters, broker count, replication factor and minimum ISR.
   Use identical isolated hosts or containers. Run one case at a time with a
   fresh database, topics, slot and event set. Create the slot before writes.
2. Use the pilot to measure startup and identify the generator ceiling. Current
   cases include cold startup. The writer schedules a whole transaction every
   batch/rate seconds, then catches up when late. For example 500 at 100/s
   means a burst every five seconds. Sixty seconds is a target, not a fixed
   sample window. Report achieved rate and number of transactions.
3. Flag achieved rate below 95% of target as underfed. Check the matching
   write-only control and generator CPU before blaming the relay. A timed-out
   drain is a failed case. Preserve logs, final backlog and timestamps, including
   runs where no report was written. Compare against the same offered load
   and separately against the same achieved rate.
4. Verify the committed ID set, duplicate count, rollback exclusion and checkpoint.
   Require zero missing, unexpected or corrupted records after recovery.
   Investigate any duplicate in uninterrupted runs. Record duplicates during
   fault injection and verify that repeated IDs have identical content.
5. Record per-run p50, p95 and p99 for client COMMIT, whole transaction and
   server commit to first unique Kafka log append. Include achieved writes/s,
   unique deliveries/s, last commit to last unique append, PostgreSQL CPU,
   I/O, updates, WAL generated and retained at write end and WAL after drain.
   Normalize WAL bytes and CPU seconds per 1,000 committed events. Separate
   peak disk usage from the slot restart LSN distance.
6. Report the median, range and paired differences across repeats. Pair by
   workload and repeat, using common controls. Treat each run as an independent
   observation. Events in the same commit share timing. Flag p99 from fewer
   than 1,000 transactions as exploratory and extend decisive cells. If the
   decision changes between repeats, rerun those pairs and show the uncertainty.
   Do not select the fastest single run.

Kafka LogAppendTime has millisecond resolution. Synchronize both clocks and
check timestamp type. This metric ends at the leader append, before consumer
processing and possibly before producer acknowledgement. A zero-ms interval
cannot yield a meaningful throughput. Delivery rate from first commit to last
append includes pacing. It does not establish maximum relay capacity.
The writer performs one INSERT per event and two timing queries per transaction.
Database statistics can lag, the polling drain check counts rows every 20 ms,
and the cgroup samples include measurement overhead. The current payload is
a string of repeated bytes and can compress unusually well.

## Additional experiments requiring harness changes

| Question | Controlled experiment | Extra evidence |
| --- | --- | --- |
| Sustainable rate and headroom | Add readiness and 30 s warm-up. Sweep 0.25, 0.5, 0.8, 1.0 and 1.2 times calibrated capacity for at least 5 min each. Use identical absolute rates for comparisons and 1, 4, 16 independent writers. | Sample eligible backlog and oldest age every second, scheduled vs actual arrival, producer ack time and checkpoint time. Require stable backlog and p99 within budget. |
| Catch-up and burst response | Preload 100k and 1M events with relay stopped and slot present. Start relay with writers stopped, then repeat under steady input. Alternate 60 s idle and 10 s at 5 times steady load. | Drain slope, time to zero backlog, peak retained WAL, first event after idle, empty polls/s. |
| Partition skew and parallelism | One hot key, 90% hot and uniform keys. One and eight topics. Cross 1, 4, 16 partitions with 1, 2, 4 polling processes. Use one active reader per slot. | Per-partition throughput and lag, per-key inversions, lock waits, starvation, CPU and memory per relay. Multiple slots duplicate the workload. |
| Real data and durability | Compare synthetic bytes with seeded realistic JSON and incompressible data. Repeat finalists with production compression, network latency and a three-broker cluster with RF 3 and min ISR 2. | Actual bytes/s, request sizes, retries, broker CPU, disk and network. One-broker Compose cannot establish failover behavior. |
| Long-term database cost | Run finalists for at least one hour with representative table history, unrelated WAL traffic, idle periods and the proposed retention job. | Table and index growth, dead tuples, vacuum, query plans, restart and confirmed LSN, relay RSS and GC. Compare equal retention horizons. |

## Failure and boundary tests

Run each applicable case for both modes on disposable infrastructure. Record
the last committed IDs, Kafka offsets, source checkpoint before and after,
duplicate IDs, duration of unavailability and recovery time.

| Trigger | Expected observation |
| --- | --- |
| Rollback, savepoint rollback, uncommitted long transaction, reverse commit order | Only committed rows arrive. Compare actual per-key order against write and commit order separately. |
| Empty and repeated nonempty dedup keys, Unicode, empty fields, nested JSON, null optional fields | Empty keys can repeat, duplicate nonempty keys fail at insertion, and delivered bytes match stored values. |
| Polling limit minus one, exactly the limit, plus one and multiple batches with a partial tail | No gaps. A new row arriving during publish does not incur the idle delay. |
| Hold the oldest row lock, add competing pollers, release it | Other eligible rows make progress and the skipped row eventually arrives. Record any inversions. |
| Kill before send, after partial broker acceptance, after ack before checkpoint and just after checkpoint | Restart from durable progress. Never skip an unacknowledged ID. Inspect replay size per source. Use deterministic pause points. |
| Stop Kafka for 5 s and 60 s, add slow acks, remove a topic, exceed the message size limit | No false checkpoint. Measure shutdown including queued writes, blocked keys, retained WAL and recovery after repair. |
| Lose PostgreSQL connection, restart database, interrupt status feedback during a slow send | Reconnect under supervision. Check slot state, duplicates and release of polling locks. |
| Wrong schema, absent publication, missing columns, busy or invalidated slot, slot created after writes | Fail visibly on invalid configuration. Identify the exact backfill range for unavailable WAL or pre-slot writes. |
| Large transaction, unrelated WAL with no outbox inserts, long idle slot | Track peak memory and retained WAL. Verify feedback never skips pending work. Define disk alert and intervention thresholds. |
| Switch modes with a nonempty table | Reconcile IDs across independent checkpoints. Rehearse backfill and rollback before any live switch. |

The existing e2e tests cover committed fixture content and rollback. The
PostgreSQL regression covers wrong schema, failed delivery, retry and partial
polling batches. The remaining injections are planned work.

## Decision record after measurement

For each profile, link the raw reports and fill in the following table. Record
the chosen settings, excluded cases, residual risks and rollback procedure.
If both modes satisfy the budgets, prefer the simpler operational fit. If neither
qualifies, identify the limiting component before proposing a redesign.

| Profile and settings | Actual events/s | Delivery p99 | COMMIT p99 vs control | CPU and WAL per 1k | Loss, duplicates, ordering | Recovery | Decision |
| --- | ---: | ---: | ---: | --- | --- | --- | --- |
| Pending measurements | | | | | | | |
