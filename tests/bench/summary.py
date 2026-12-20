"""Versioned CSV exports for single benchmarks and workload matrices."""

import csv
import json
from pathlib import Path


PLAN_FIELDS = (
    "repeat", "order", "rate", "batch", "payload_bytes", "partitions",
    "mode", "relay_batch", "poll_interval_ms", "events",
)
FIELDS = PLAN_FIELDS + (
    "status", "path", "actual_rate", "commit_p99_ms", "kafka_p99_ms",
    "duplicates", "missing", "wal_bytes",
)
STATS = (
    "commits", "rows_inserted", "rows_updated", "blocks_read", "blocks_hit",
    "active_ms", "read_ms", "write_ms",
)
DATABASE_FIELDS = (
    "commit_p50_ms", "commit_p95_ms", "cpu_seconds", "mean_cpu_cores",
    "slot_retained_bytes", *STATS,
)
FIELDS_V2 = FIELDS + DATABASE_FIELDS
ASSETS = Path(__file__).resolve().parent / "dashboard"


def measurements(report, path):
    """Keep absent delivery metrics empty, distinct from a measured zero."""
    write = report["write"]
    database = report["database"]
    stats = database.get("stats", {})
    delivery = report.get("delivery", {})
    target = report["config"]["target_events_per_second"]

    return {
        "status": "ok" if write["events_per_second"] >= 0.95 * target else "underfed",
        "path": str(path),
        "actual_rate": write["events_per_second"],
        "commit_p99_ms": write["commit"]["p99_ms"],
        "kafka_p99_ms": delivery.get("commit_to_kafka", {}).get("p99_ms"),
        "duplicates": delivery.get("duplicates"),
        "missing": delivery.get("missing"),
        "wal_bytes": database["wal"]["generated_bytes"],
        "commit_p50_ms": write["commit"].get("p50_ms"),
        "commit_p95_ms": write["commit"].get("p95_ms"),
        "cpu_seconds": database.get("cpu_seconds"),
        "mean_cpu_cores": database.get("mean_cpu_cores"),
        "slot_retained_bytes": database["wal"].get("slot_retained_bytes"),
        **{key: stats.get(key) for key in STATS},
    }


def case_row(report, order):
    """Match the matrix convention for settings that only affect some modes."""
    cfg = report["config"]
    mode = report["mode"]
    return {
        "repeat": 1,
        "order": order,
        "rate": cfg["target_events_per_second"],
        "batch": cfg["transaction_size"],
        "payload_bytes": cfg["payload_bytes"],
        "partitions": cfg["partitions"] if mode in ("polling", "replication") else None,
        "mode": mode,
        "relay_batch": cfg["polling_batch"] if mode == "polling" else None,
        "poll_interval_ms": cfg.get("poll_interval_ms") if mode == "polling" else None,
        "events": cfg["events"],
        **measurements(report, mode + ".json"),
    }


def write_summary(directory, rows):
    """Keep the original export stable for consumers that expect exactly 18 fields."""
    rows = list(rows)
    legacy = ({key: row.get(key) for key in FIELDS} for row in rows)
    write_csv(directory / "summary.csv", FIELDS, legacy)

    path = directory / "summary-v2.csv"
    write_csv(path, FIELDS_V2, rows)
    return render_dashboard(path)


def write_csv(path, fields, rows):
    """Publish complete files so a reader never sees a partially written case."""
    temporary = path.with_suffix(".csv.tmp")
    with temporary.open("w", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)

    temporary.replace(path)


def render_dashboard(path):
    """Embed the CSV so the same browser code handles file:// and file uploads."""
    with path.open(encoding="utf-8-sig", newline="") as source:
        if tuple(next(csv.reader(source), ())) not in (FIELDS, FIELDS_V2):
            raise ValueError("Expected a GoBoX summary CSV v1 or v2 header in {}".format(path))
        source.seek(0)
        data = {"fields": FIELDS, "databaseFields": DATABASE_FIELDS, "name": path.name, "csv": source.read()}

    page = (ASSETS / "index.html").read_text(encoding="utf-8")
    for asset in ("style.css", "data.js", "view.js"):
        page = page.replace("{{" + asset + "}}", (ASSETS / asset).read_text(encoding="utf-8"))

    # A quoted CSV cell may itself contain a closing script tag.
    page = page.replace("{{dataset}}", json.dumps(data).replace("<", "\\u003c"))
    target = path.with_name("dashboard.html")
    temporary = target.with_suffix(".html.tmp")
    temporary.write_text(page, encoding="utf-8")
    temporary.replace(target)
    return target


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Build a standalone dashboard from summary.csv")
    parser.add_argument("csv", type=Path)
    args = parser.parse_args()
    print("Benchmark dashboard:", render_dashboard(args.csv).resolve())
