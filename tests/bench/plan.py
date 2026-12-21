"""Print the proposed benchmark cases as CSV without running any workloads."""

import argparse
import csv
import itertools
import random
import sys

from summary import PLAN_FIELDS


PILOT = (
    # Target events/s, events per transaction, payload bytes, partitions.
    (10, 1, 256, 1),
    (1000, 1, 256, 4),
    (1000, 50, 256, 4),
    (5000, 50, 256, 4),
    (5000, 500, 4096, 16),
    (100, 10, 65536, 4),
)


def pilot_cases():
    """Pair each workload with both write controls and both delivery modes."""
    for rate, batch, payload, partitions in PILOT:
        for mode in ("write-only", "write-slot"):
            yield (rate, batch, payload, None, mode, None, None)
        yield (rate, batch, payload, partitions, "replication", None, None)
        yield (rate, batch, payload, partitions, "polling", 500, 25)


def full_cases():
    """Cross only dimensions that affect each mode."""
    for workload in itertools.product((100, 1000, 5000), (1, 10, 50, 500), (256, 4096, 65536)):
        for mode in ("write-only", "write-slot"):
            yield (*workload, None, mode, None, None)
        for partitions in (1, 4, 16):
            yield (*workload, partitions, "replication", None, None)
            for batch, interval in itertools.product((100, 500, 2000), (1, 25, 250)):
                yield (*workload, partitions, "polling", batch, interval)


def write_plan(output, phase, seed=42):
    """Write the same shuffled plan for the CLI and the pilot runner."""
    if phase == "pilot":
        cases, repeats = list(pilot_cases()), 3
    else:
        cases, repeats = list(full_cases()), 5

    rng = random.Random(seed)
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(PLAN_FIELDS)
    for repeat in range(1, repeats + 1):
        rng.shuffle(cases)
        for order, case in enumerate(cases, 1):
            writer.writerow((repeat, order, *case, case[0] * 60))


def main():
    """Produce a repeatable run order with one independently provisioned case per row."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("pilot", "full"))
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    write_plan(sys.stdout, args.phase, args.seed)


if __name__ == "__main__":
    main()
