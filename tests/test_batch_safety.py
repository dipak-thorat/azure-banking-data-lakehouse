import csv
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from local_etl import connect, run, VersionConflict, FIELDS, CONFIG


class BatchSafety(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = connect(":memory:")
        self.addCleanup(self.db.close)
        run(self.db, ROOT / "data/full.csv")
        with (ROOT / "data/full.csv").open() as f:
            self.row = list(csv.reader(f))[1]

    def batch(self, *rows, name="delta.csv"):
        path = Path(self.tmp.name) / name
        with path.open("w", newline="") as f:
            writer = csv.writer(f)
            writer.writerows([FIELDS, *rows])
        return path

    def snapshot(self):
        return list(self.db.iterdump())

    def test_same_batch_even_when_superseded(self):
        row = ["X", *self.row[1:]]
        other = [*row[:4], "0.01", row[-1]]
        later = [*row[:-1], "2026-01-02T00:00:00"]
        for rows in [(row, later, other), (other, row, later)]:
            before = self.snapshot()
            with self.assertRaises(VersionConflict):
                run(self.db, self.batch(*rows))
            self.assertEqual(self.snapshot(), before)

    def test_persisted_version_conflict_and_recovery(self):
        before = self.snapshot()
        with self.assertRaises(VersionConflict):
            run(self.db, self.batch([*self.row[:4], "0.01", self.row[-1]]))
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(run(self.db, self.batch(self.row))["status"], "SUCCESS")

    def test_conflict_with_historical_version(self):
        run(self.db, self.batch([*self.row[:-1], "2026-01-02T00:00:00"]))
        before = self.snapshot()
        with self.assertRaises(VersionConflict):
            run(self.db, self.batch([self.row[0], "OTHER", *self.row[2:]], name="late.csv"))
        self.assertEqual(self.snapshot(), before)

    def test_normalized_duplicate(self):
        equivalent = [*self.row[:4], "+" + self.row[4], self.row[-1]]
        result = run(self.db, self.batch(self.row, equivalent))
        self.assertEqual(result["duplicates"], 1)

    def test_threshold_is_transactional(self):
        before = self.snapshot()
        invalid = [*self.row[:4], "", self.row[-1]]
        with self.assertRaisesRegex(ValueError, "DQ_REJECT_RATE"):
            run(self.db, self.batch(self.row, invalid), max_reject_rate=0.49)
        self.assertEqual(before, self.snapshot())
        result = run(self.db, self.batch(self.row, invalid), max_reject_rate=0.5)
        self.assertEqual(result["reject_rate"], 0.5)

    def test_customer_totals(self):
        from history import build_history
        run(self.db, ROOT / "data/incremental.csv")
        build_history(self.db)
        self.assertEqual(self.db.execute("SELECT COUNT(customer_sk),SUM(amount_cents) FROM fact_activity").fetchone(),
                         (13, 244000))
        self.assertFalse(self.db.execute("SELECT customer_id FROM dim_customer GROUP BY customer_id HAVING SUM(is_current)<>1").fetchall())
        by_customer = dict(self.db.execute("SELECT entity,SUM(amount_cents) FROM silver GROUP BY entity"))
        self.assertEqual(by_customer, dict(self.db.execute(
            "SELECT customer_id,SUM(amount_cents) FROM fact_activity JOIN dim_customer USING(customer_sk) GROUP BY customer_id")))

    def test_environment_and_deployment_contract(self):
        import json
        profiles = CONFIG["profiles"]
        self.assertEqual(set(profiles), {"dev", "test", "prod"})
        template = json.loads((ROOT / "deployment/arm-template.json").read_text())
        for profile in profiles:
            params = json.loads((ROOT / f"deployment/{profile}.example.json").read_text())
            self.assertFalse(set(params["parameters"]) - set(template["parameters"]))
        for path in (ROOT / "adf").glob("PL_*.json"):
            expected = json.loads(path.read_text())
            pipeline = next(r for r in template["resources"] if f"/{path.stem}'" in r["name"])
            self.assertEqual(expected["properties"], pipeline["properties"])
