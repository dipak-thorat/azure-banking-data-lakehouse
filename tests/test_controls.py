"""Regression scenarios for the release controls."""
import sqlite3
import unittest
from pathlib import Path

import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from local_etl import connect, run

from history import build_history
from repair import initialize, revise, resume


class Controls(unittest.TestCase):
    def setUp(self):
        self.db = connect(":memory:")
        self.addCleanup(self.db.close)
        for name in ["full", "incremental"]:
            run(self.db, ROOT / f"data/{name}.csv")
        build_history(self.db)

    def test_repair_only_changed_customer(self):
        db = self.db
        db.execute("DELETE FROM customer_changes WHERE customer_id='CUST01' AND segment='Plus'")
        db.commit()
        initialize(db)
        read = lambda: db.execute("SELECT segment FROM published_fact WHERE transaction_id='B003'").fetchone()[0]
        with self.assertRaises(RuntimeError):
            revise(db, "CUST01", "Plus", "2025-01-02", interrupt=True)
        self.assertEqual(read(), "Standard")
        count = resume(db)
        self.assertEqual(count, db.execute("SELECT COUNT(*) FROM silver WHERE entity='CUST01'").fetchone()[0])
        self.assertLess(count, 13)
        self.assertEqual(read(), "Plus")
        self.assertEqual(resume(db), 0)
        self.assertEqual(db.execute("SELECT COUNT(DISTINCT transaction_id) FROM published_fact").fetchone()[0], 13)

    def test_mask(self):
        rows = self.db.execute("SELECT entity,masked_customer FROM silver JOIN masked_activity USING(id)").fetchall()
        self.assertEqual(len(rows), 13)
        for raw, masked in rows:
            self.assertEqual(masked, "****" + raw[-2:])
            self.assertNotIn(raw, masked)

if __name__ == "__main__":
    unittest.main(verbosity=2)
