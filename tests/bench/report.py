"""Render benchmark JSON files as a standalone HTML dashboard."""

import argparse
import html
import json
from pathlib import Path

from summary import case_row, write_summary


CASES = (
    ("write-only", "Write only"),
    ("write-slot", "Idle slot"),
    ("polling", "Polling"),
    ("replication", "Replication"),
)

PAGE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>GoBoX benchmark</title>
<style>
:root { color-scheme: light; color: #202f36; background: #f5f7f5; font: 16px system-ui, sans-serif; }
body { margin: 0; }
header, main { max-width: 1200px; margin: auto; padding: 1.6rem clamp(1rem, 4vw, 3rem); }
header { padding-top: 3rem; padding-bottom: .5rem; }
h1 { margin: 0 0 .45rem; font-size: clamp(2rem, 5vw, 3.6rem); letter-spacing: -.05em; }
h2 { margin: 0 0 .75rem; }
h3 { margin: 0 0 1rem; font-size: 1rem; }
a { color: #145964; }
header p, .note { color: #465e68; line-height: 1.5; }
section { margin-bottom: 2rem; }
.grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(100%, 290px), 1fr)); gap: .85rem; }
article, details { background: white; border: 1px solid #dce5e2; border-radius: .65rem; padding: 1rem; }
.bar-row { display: grid; grid-template-columns: 6rem 1fr auto; align-items: center; gap: .5rem; margin: .55rem 0; font-size: .86rem; }
.track { background: #edf2ef; border-radius: 2px; height: .66rem; overflow: hidden; }
.bar { display: block; height: 100%; background: #518078; }
.bar.polling { background: #aa602a; }
.bar.replication { background: #316a9b; }
.bar.write-slot { background: #758550; }
.value { font-variant-numeric: tabular-nums; white-space: nowrap; text-align: right; }
small { color: #526671; }
summary { cursor: pointer; font-weight: 650; }
.table-wrap { overflow-x: auto; }
table { width: 100%; border-collapse: collapse; margin-top: .55rem; font-size: .9rem; }
th, td { padding: .5rem .65rem; border-bottom: 1px solid #e5ece9; text-align: right; white-space: nowrap; }
th:first-child { text-align: left; }
@media print { section, article { break-inside: avoid; } }
</style>
</head>
<body>
<header>
<h1>GoBoX benchmark</h1>
<p>{workload}</p>
<p><a href="dashboard.html">Interactive comparison</a> · <a href="summary-v2.csv">Download CSV with PostgreSQL metrics</a> · <a href="results.json">Download JSON results</a></p>
</header>
<main>{sections}</main>
</body>
</html>
"""


def nested_value(report, path):
    """Return None when a metric does not apply to a case."""
    for key in path.split("."):
        if report is None:
            return None
        report = report.get(key)
    return report


def load_reports(directory):
    """Read the known case files in display order."""
    reports = []
    for mode, _ in CASES:
        path = directory / f"{mode}.json"
        if path.exists():
            report = json.loads(path.read_text(encoding="utf-8"))
            if report["mode"] != mode or report["version"] != 1:
                raise ValueError(f"unsupported benchmark report: {path}")
            reports.append(report)
    if not reports:
        raise ValueError(f"no benchmark case files in {directory}")
    if any(report["config"] != reports[0]["config"] for report in reports):
        raise ValueError("benchmark cases have different workload settings")
    return reports


def format_metric(value, decimals, unit=""):
    """Use spaces for thousands and show long millisecond values in seconds."""
    if unit == "ms" and abs(value) >= 1000:
        value, unit, decimals = value / 1000, "s", 3
    number = f"{value:,.{decimals}f}".replace(",", "\u202f")
    if decimals:
        number = number.rstrip("0").rstrip(".")
    return f"{number} {unit}" if unit else number


def table_cell(value, unit):
    """Render a value with its own unit or mark it as unavailable."""
    if value is None:
        return '<td aria-label="Not applicable">N/A</td>'
    decimals = 3 if isinstance(value, float) else 0
    return f"<td>{format_metric(value, decimals, unit)}</td>"


def chart(title, unit, rows, baseline=None):
    """Render a bar for each measured case and optionally show change from the baseline."""
    maximum = max((value for _, _, value in rows), default=0)
    bars = []
    for mode, label, value in rows:
        width = 100 * value / maximum if maximum else 0
        delta = ""
        if baseline and mode != "write-only":
            delta = f" <small>({(value / baseline - 1) * 100:+.0f}%)</small>"
        bars.append(
            f'<div class="bar-row"><span>{label}</span>'
            f'<div class="track" aria-hidden="true"><span class="bar {mode}" style="width:{width:.2f}%"></span></div>'
            f'<span class="value">{format_metric(value, 3, unit)}{delta}</span></div>'
        )
    return f"<article><h3>{title}</h3>{''.join(bars)}</article>"


def metric_chart(reports, title, unit, path, compare=False):
    """Select the cases with a value for the requested metric."""
    by_mode = {report["mode"]: report for report in reports}
    rows = []
    for mode, label in CASES:
        value = nested_value(by_mode.get(mode), path)
        if value is not None:
            rows.append((mode, label, value))
    baseline = nested_value(by_mode.get("write-only"), path) if compare else None
    return chart(title, unit, rows, baseline) if rows else ""


def metrics_table(reports, metrics):
    """Display absolute values for all reported cases, leaving unavailable cells explicit."""
    labels = dict(CASES)
    headings = "".join(f"<th scope='col'>{labels[report['mode']]}</th>" for report in reports)
    rows = []
    for title, path, *units in metrics:
        unit = units[0] if units else ""
        cells = "".join(table_cell(nested_value(report, path), unit) for report in reports)
        rows.append(f"<tr><th scope='row'>{title}</th>{cells}</tr>")
    return (
        '<div class="table-wrap"><table>'
        f'<thead><tr><th scope="col">Metric</th>{headings}</tr></thead>'
        f"<tbody>{''.join(rows)}</tbody></table></div>"
    )


def render_report(reports):
    """Build the dashboard from the exported benchmark data."""
    write_charts = [
        ("COMMIT p95", "ms", "write.commit.p95_ms"),
        ("Transaction p95", "ms", "write.transaction.p95_ms"),
        ("Write throughput", "events/s", "write.events_per_second"),
    ]
    database_charts = [
        ("PostgreSQL CPU time", "s", "database.cpu_seconds"),
        ("Generated WAL", "MB", "database.wal.generated_mb"),
        ("WAL per 1,000 events", "MB", "database.wal.mb_per_1000"),
        ("CPU per 1,000 events", "s", "database.cpu_seconds_per_1000"),
        ("Retained slot WAL", "MB", "database.wal.retained_mb"),
    ]
    delivery_charts = [
        ("Commit to Kafka p95", "ms", "delivery.commit_to_kafka.p95_ms"),
        ("Last commit to last append", "ms", "delivery.last_commit_to_last_append_ms"),
        ("Delivery throughput", "events/s", "delivery.events_per_second"),
    ]
    dashboard = with_display_metrics(reports)
    sections = [
        render_section(dashboard, "Write performance", write_charts, compare=True),
        render_section(dashboard, "PostgreSQL load", database_charts),
        render_section(dashboard, "Kafka delivery", delivery_charts),
        f"<details open><summary>All metrics</summary>{metrics_table(dashboard, METRICS)}</details>",
    ]
    config = reports[0]["config"]
    workload = (
        f"{format_metric(config['events'], 0)} events per case · target {format_metric(config['target_events_per_second'], 0)} events/s"
        f" · {config['transaction_size']} events per transaction · {config['payload_bytes']} payload bytes"
        f" · {config['partitions']} Kafka partitions · polling batch {config['polling_batch']}"
    )
    if "poll_interval_ms" in config:
        workload += f" · poll interval {config['poll_interval_ms']:g} ms"
    return PAGE.replace("{workload}", html.escape(workload)).replace("{sections}", "".join(sections))


def with_display_metrics(reports):
    """Add normalized and baseline-relative metrics without changing the source reports."""
    baseline = next((report for report in reports if report["mode"] == "write-only"), None)
    dashboard = []
    for report in reports:
        database = dict(report["database"])
        wal = dict(database["wal"])
        wal["generated_mb"] = wal["generated_bytes"] / 1e6
        if "slot_retained_bytes" in wal:
            wal["retained_mb"] = wal["slot_retained_bytes"] / 1e6

        scale = 1000 / report["write"]["events"]
        wal["mb_per_1000"] = wal["generated_mb"] * scale
        if "cpu_seconds" in database:
            database["cpu_seconds_per_1000"] = database["cpu_seconds"] * scale
        database["wal"] = wal

        comparison = {}
        if baseline:
            for name in ("commit", "transaction"):
                p95 = report["write"][name]["p95_ms"]
                initial = baseline["write"][name]["p95_ms"]
                comparison[f"{name}_p95_ms"] = p95 - initial
                if initial > 0:
                    comparison[f"{name}_p95_percent"] = (p95 / initial - 1) * 100
        dashboard.append({**report, "database": database, "baseline_delta": comparison})
    return dashboard


def render_section(reports, title, definitions, compare=False):
    """Omit sections for which the selected cases supplied no measurements."""
    cards = "".join(metric_chart(reports, *definition, compare=compare) for definition in definitions)
    if not cards:
        return ""
    note = '<p class="note">Percentages compare with the write-only case.</p>' if compare and any(
        report["mode"] == "write-only" for report in reports
    ) else ""
    return f'<section><h2>{title}</h2>{note}<div class="grid">{cards}</div></section>'


METRICS = (
    ("Written events", "write.events"),
    ("Writer transactions", "write.transactions"),
    ("Write window (s)", "write.elapsed_seconds"),
    ("Write throughput (events/s)", "write.events_per_second"),
    ("COMMIT p50 (ms)", "write.commit.p50_ms"),
    ("COMMIT p95 (ms)", "write.commit.p95_ms"),
    ("COMMIT p99 (ms)", "write.commit.p99_ms"),
    ("Transaction p50 (ms)", "write.transaction.p50_ms"),
    ("Transaction p95 (ms)", "write.transaction.p95_ms"),
    ("Transaction p99 (ms)", "write.transaction.p99_ms"),
    ("COMMIT p95 vs. write only (ms)", "baseline_delta.commit_p95_ms"),
    ("COMMIT p95 vs. write only (%)", "baseline_delta.commit_p95_percent"),
    ("Transaction p95 vs. write only (ms)", "baseline_delta.transaction_p95_ms"),
    ("Transaction p95 vs. write only (%)", "baseline_delta.transaction_p95_percent"),
    ("PostgreSQL CPU time (s)", "database.cpu_seconds"),
    ("PostgreSQL average CPU cores", "database.mean_cpu_cores"),
    ("CPU per 1,000 events (s)", "database.cpu_seconds_per_1000"),
    ("PostgreSQL commits", "database.stats.commits"),
    ("Rows inserted", "database.stats.rows_inserted"),
    ("Rows updated", "database.stats.rows_updated"),
    ("Blocks read", "database.stats.blocks_read"),
    ("Buffer hits", "database.stats.blocks_hit"),
    ("Database active time (ms)", "database.stats.active_ms"),
    ("Block read time (ms)", "database.stats.read_ms"),
    ("Block write time (ms)", "database.stats.write_ms"),
    ("WAL generated during write (bytes)", "database.wal.generated_bytes"),
    ("WAL per 1,000 events (MB)", "database.wal.mb_per_1000"),
    ("Slot WAL retained after write (bytes)", "database.wal.slot_retained_bytes"),
    ("WAL generated through drain (bytes)", "delivery.wal_after_drain.generated_bytes"),
    ("Slot WAL retained after drain (bytes)", "delivery.wal_after_drain.slot_retained_bytes"),
    ("Delivery throughput (events/s)", "delivery.events_per_second"),
    ("First commit to last append (s)", "delivery.first_commit_to_last_append_seconds"),
    ("Last commit to last append", "delivery.last_commit_to_last_append_ms", "ms"),
    ("Commit to Kafka p50", "delivery.commit_to_kafka.p50_ms", "ms"),
    ("Commit to Kafka p95", "delivery.commit_to_kafka.p95_ms", "ms"),
    ("Commit to Kafka p99", "delivery.commit_to_kafka.p99_ms", "ms"),
    ("Unique Kafka events", "delivery.unique"),
    ("Duplicate Kafka events", "delivery.duplicates"),
    ("Missing Kafka events", "delivery.missing"),
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="directory containing the case JSON files")
    args = parser.parse_args()
    reports = load_reports(args.directory)

    # Keep case metrics intact in the combined export so it remains machine readable.
    (args.directory / "results.json").write_text(json.dumps(reports, indent=2) + "\n", encoding="utf-8")
    rows = (case_row(report, order) for order, report in enumerate(reports, 1))
    dashboard = write_summary(args.directory, rows)
    print(f"Benchmark dashboard: {dashboard.resolve()}")

    page = args.directory / "report.html"
    page.write_text(render_report(reports), encoding="utf-8")
    print(f"Benchmark report: {page.resolve()}")


if __name__ == "__main__":
    main()
