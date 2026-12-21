"""Run the shuffled GoBoX pilot locally, keeping one report and log per attempt."""

import argparse
import csv
import io
import json
import subprocess
import sys
import tempfile
from pathlib import Path

from plan import write_plan
from summary import measurements, write_summary


ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "artifacts" / "bench"


def command(row):
    args = ["-{}={}".format(key.replace("_", "-"), row[key])
            for key in ("events", "rate", "batch", "payload_bytes", "partitions", "relay_batch")
            if row[key]]
    if row["poll_interval_ms"]:
        args.append("-poll-interval={}ms".format(row["poll_interval_ms"]))
    return ["make", "bench", "BENCH_MODES=" + row["mode"], "BENCH_ARGS=" + " ".join(args)]


def run_case(root, number, row):
    case = root / "{:02d}-{}".format(number, row["mode"])
    case.mkdir(exist_ok=True)
    result = case / "result.json"
    if result.exists():
        cached = json.loads(result.read_text())
        if "commit_p50_ms" in cached:
            return cached

        # Older pilots cache only v1 fields. Recover the original measurements.
        report = (root / cached["path"]).resolve()
        if case.resolve() not in report.parents or report.name != "results.json":
            raise ValueError("Unexpected cached result path for {}".format(case))
        return read_result(root, report, row["mode"])

    attempt = Path(tempfile.mkdtemp(dir=str(case), prefix="attempt-"))
    log = attempt / "bench.log"
    with log.open("w") as stream:
        status = subprocess.call(command(row) + ["BENCH_REPORT_ROOT=" + str(attempt)],
                                 cwd=str(ROOT), stdout=stream, stderr=subprocess.STDOUT)
    if status:
        print("  FAILED, see", log, flush=True)
        return {"status": "failed", "path": str(log.relative_to(root))}

    report, = attempt.glob("run-*/results.json")
    record = read_result(root, report, row["mode"])
    temp = case / "result.tmp"
    temp.write_text(json.dumps(record) + "\n")
    temp.replace(result)
    return record


def read_result(root, report, mode):
    """Pilot attempts contain exactly one benchmark case."""
    data, = json.loads(report.read_text())
    if data["mode"] != mode:
        raise ValueError("Unexpected mode in {}".format(report))

    return measurements(data, report.relative_to(root))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--resume", type=Path, help="previous pilot directory")
    args = parser.parse_args()

    output = io.StringIO()
    write_plan(output, "pilot")
    plan = output.getvalue()
    rows = list(csv.DictReader(io.StringIO(plan)))
    if args.dry_run:
        for row in rows:
            print(" ".join(command(row)[:3]), repr(command(row)[3]))
        return 0

    subprocess.check_call(["docker", "info"], stdout=subprocess.DEVNULL)
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=str(ROOT)).decode()
    if args.resume:
        root = args.resume.resolve()
        if (root / "pilot.csv").read_text() != plan or (root / "revision").read_text() != revision:
            parser.error("Plan or Git revision changed. Start a fresh pilot.")
    else:
        OUTPUT.mkdir(parents=True, exist_ok=True)
        root = Path(tempfile.mkdtemp(dir=str(OUTPUT), prefix="pilot-"))
        (root / "pilot.csv").write_text(plan)
        (root / "revision").write_text(revision)

    print("Results:", root, flush=True)
    print("Dashboard:", root / "dashboard.html")
    print("Resume: caffeinate -i python3 tests/bench/pilot.py --resume", root, flush=True)

    failed = 0
    completed = []
    for i, row in enumerate(rows, 1):
        print("[{}/{}] {mode} rate={rate} batch={batch} payload={payload_bytes}".format(
            i, len(rows), **row), flush=True)
        result = run_case(root, i, row)
        completed.append(dict(row, **result))
        write_summary(root, completed)

        print(" ", result["status"], flush=True)
        failed += result["status"] == "failed"

    print("Finished. Failed cases:", failed, "Summary:", root / "summary-v2.csv")
    return int(failed > 0)


if __name__ == "__main__":
    sys.exit(main())
