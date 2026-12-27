import sys, unittest, tempfile
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"src"))
from local_etl import connect, run, CONFIG, FLOOR

class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.con=connect(Path(self.tmp.name)/"test.sqlite")
    def tearDown(self):
        self.con.close();self.tmp.cleanup()
    def batch(self,name,**kwargs):
        return run(self.con,ROOT/"data"/(name+".csv"),**kwargs)
    def test_full_and_incremental(self):
        a=self.batch("full")
        self.assertEqual((a["raw"],a["valid"],a["rejected"],a["duplicates"],a["silver_count"],a["silver_total_cents"]),(12, 11, 1, 1, 10, 131725))
        b=self.batch("incremental")
        self.assertEqual((b["raw"],b["valid"],b["rejected"],b["duplicates"],b["silver_count"],b["silver_total_cents"]),(8, 7, 1, 2, 13, 244000))
        self.assertEqual(self.con.execute("SELECT SUM(total_cents) FROM gold").fetchone()[0],244000)
    def test_replay(self):
        self.batch("full"); self.batch("incremental")
        self.assertEqual(self.batch("incremental")["status"],"SKIPPED")
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM silver").fetchone()[0],13)
    def test_failure_rollback_and_retry(self):
        self.batch("full")
        before=self.con.execute("SELECT * FROM control").fetchall()
        with self.assertRaises(RuntimeError):
            self.batch("incremental",fail=True)
        self.assertEqual(self.con.execute("SELECT * FROM control").fetchall(),before)
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM silver").fetchone()[0],10)
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM audit").fetchone()[0],1)
        self.assertEqual(self.batch("incremental")["silver_count"],13)
    def test_schema_mismatch(self):
        bad=Path(self.tmp.name)/"bad.csv";bad.write_text("wrong,columns\n1,2\n")
        with self.assertRaises(ValueError):run(self.con,bad)
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM bronze").fetchone()[0],0)
    def test_changed_file(self):
        self.batch("full")
        path=Path(self.tmp.name)/"full.csv"
        path.write_bytes((ROOT/"data/full.csv").read_bytes()+b"\n")
        with self.assertRaises(ValueError):run(self.con,path)

    def test_late_and_stale_transactions(self):
        self.batch("full")
        self.batch("incremental")
        rows = dict(self.con.execute("SELECT id, amount_cents FROM silver"))
        self.assertEqual((rows["B009"], rows["B001"]), (87550, 12500))

    def test_point_in_time_join(self):
        from history import build_history
        self.batch("full")
        self.batch("incremental")
        build_history(self.con)
        rows = self.con.execute("SELECT id, segment, masked_customer FROM masked_activity").fetchall()
        self.assertEqual(len(rows), 13)
        self.assertTrue(all(segment and masked.startswith("****") for _, segment, masked in rows))
        self.assertIn(("B001", "Standard", "****01"), rows)
        self.assertIn(("B003", "Plus", "****01"), rows)
        self.assertIn(("B011", "Plus", "****01"), rows)
        self.assertIn(("B007", "Premium", "****01"), rows)


    def test_amount_contract(self):
        from local_etl import clean, FIELDS
        row = dict(zip(FIELDS, ["ID", "A", CONFIG["groups"][0], "2025-01-01",
                                "1", "2025-01-01T12:00:00"]))
        for amount in ("1e3", "1.000", "1_000", "-0", ".50", "1.", "10000000000000000", "NaN"):
            with self.subTest(amount=amount), self.assertRaises(ValueError):
                clean(dict(row, amount=amount))
        for amount, cents in (("+12.5", 1250), ("0", 0), ("9999999999999999.99", 10**18-1)):
            self.assertEqual(clean(dict(row, amount=amount))[4], cents)

    def test_scientific_notation_quarantined(self):
        self.batch("full")
        path = Path(self.tmp.name) / "amount.csv"
        header, row, *_ = (ROOT / "data/incremental.csv").read_text().splitlines()
        fields = row.split(",")
        fields[4] = "1e3"
        path.write_text(header + "\n" + ",".join(fields) + "\n")
        result = run(self.con, path)
        self.assertEqual((result["valid"], result["rejected"]), (0, 1))

if __name__ == "__main__":
    unittest.main()
