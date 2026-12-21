"""Regression tests for the CSV consumed by the interactive benchmark page."""

import csv
import io
import json
import tempfile
import unittest
from pathlib import Path

from plan import write_plan
from summary import FIELDS, FIELDS_V2, PLAN_FIELDS, case_row, measurements, render_dashboard, write_summary


HEADER = (
    "repeat,order,rate,batch,payload_bytes,partitions,mode,relay_batch,poll_interval_ms,"
    "events,status,path,actual_rate,commit_p99_ms,kafka_p99_ms,duplicates,missing,wal_bytes"
)


def report(mode):
    return {
        "mode": mode,
        "config": {
            "events": 600, "target_events_per_second": 10, "transaction_size": 1,
            "payload_bytes": 256, "partitions": 1, "polling_batch": 500, "poll_interval_ms": 25,
        },
        "write": {"events_per_second": 9.5, "commit": {"p99_ms": 0.25}},
        "database": {"wal": {"generated_bytes": 20000}},
    }


class SummaryTests(unittest.TestCase):
    def test_existing_header_and_plan(self):
        self.assertEqual(",".join(FIELDS), HEADER)
        for phase, count in (("pilot", 72), ("full", 5760)):
            plan = io.StringIO()
            write_plan(plan, phase)
            rows = csv.DictReader(io.StringIO(plan.getvalue()))
            self.assertEqual(rows.fieldnames, list(PLAN_FIELDS))
            self.assertEqual(len(list(rows)), count)

    def test_controls_and_rate_threshold(self):
        case = report("write-only")
        row = case_row(case, 1)
        self.assertEqual(row["status"], "ok")
        for key in ("partitions", "relay_batch", "poll_interval_ms", "kafka_p99_ms", "missing", "duplicates"):
            self.assertIsNone(row[key])

        case["write"]["events_per_second"] = 9.49
        self.assertEqual(measurements(case, "run.json")["status"], "underfed")

    def test_standalone_page_embeds_original_csv_safely(self):
        case = report("polling")
        case["delivery"] = {"commit_to_kafka": {"p99_ms": 0}, "missing": 0, "duplicates": 0}
        row = case_row(case, 1)
        row["path"] = 'local,"quoted"\n</script><script>alert(1)</script>'

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            html = write_summary(root, [row]).read_text(encoding="utf-8")
            source = (root / "summary-v2.csv").read_bytes().decode("utf-8")

        self.assertNotIn("<script>alert(1)", html)
        embedded = json.loads(html.split('id="dataset">', 1)[1].split("</script>", 1)[0])
        self.assertEqual(embedded["csv"], source)
        parsed = next(csv.DictReader(io.StringIO(source)))
        self.assertEqual(parsed["path"], row["path"])
        self.assertEqual(parsed["kafka_p99_ms"], "0")

    def test_database_export_preserves_v1_and_optional_values(self):
        case = report("write-slot")
        case["write"]["commit"].update(p50_ms=0.1, p95_ms=0.2)
        case["database"]["stats"] = {"rows_updated": 0, "blocks_read": 10}
        case["database"]["wal"]["slot_retained_bytes"] = 2500
        row = case_row(case, 1)

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_summary(root, [row])
            with (root / "summary-v2.csv").open() as source:
                results = csv.DictReader(source)
                self.assertEqual(results.fieldnames, list(FIELDS_V2))
                extended = next(results)

            with (root / "summary.csv").open() as source:
                legacy = next(csv.DictReader(source))
            self.assertEqual(legacy, {key: extended[key] for key in FIELDS})
            self.assertNotIn("mean_cpu_cores", legacy)
            self.assertTrue(render_dashboard(root / "summary.csv").exists())

        self.assertEqual(extended["commit_p95_ms"], "0.2")
        self.assertEqual(extended["mean_cpu_cores"], "")
        self.assertEqual(extended["rows_updated"], "0")
        self.assertEqual(extended["blocks_read"], "10")
        self.assertEqual(extended["slot_retained_bytes"], "2500")

    def test_invalid_header_preserves_last_dashboard(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            page = write_summary(root, [case_row(report("write-only"), 1)])
            original = page.read_bytes()
            (root / "summary.csv").write_text("not,a,summary\n")
            with self.assertRaises(ValueError):
                render_dashboard(root / "summary.csv")
            self.assertEqual(page.read_bytes(), original)
