"""Rebuild the sample and compare the documented queries with SQLite."""
import re
import unittest
from contextlib import closing
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from local_etl import connect, run
from history import build_history


def load():
    db = connect(":memory:")
    for name in ("full.csv", "incremental.csv"):
        run(db, ROOT / "data" / name)
    build_history(db)
    return db


def render(db, sql):
    cursor = db.execute(sql)
    header = " | ".join(col[0] for col in cursor.description)
    rows = [" | ".join(map(str, row)) for row in cursor]
    return "\n".join([header] + (rows or ["(0 rows)"]))


class WorkflowOutput(unittest.TestCase):
    def test_project_flow(self):
        guide = (ROOT / "PROJECT_FLOW.md").read_text(encoding="utf-8")
        examples = re.findall(
            r"```sql\n(.*?)\n```\n\n\*\*Observed SQLite output\*\*\n\n```text\n(.*?)\n```",
            guide, re.DOTALL
        )
        self.assertEqual(len(examples), 2)
        with closing(load()) as db:
            db.execute("PRAGMA query_only=ON")
            for query, expected in examples:
                with self.subTest(query=query):
                    self.assertEqual(render(db, query), expected)
            self.assertEqual(render(db, GOLD), EXPECTED)


GOLD = "SELECT * FROM gold ORDER BY business_date, category;"
EXPECTED = """business_date | category | record_count | total_cents
2024-12-30 | Insurance | 1 | 87550
2025-01-01 | Credit Card | 1 | 4050
2025-01-01 | Savings | 1 | 12500
2025-01-02 | Insurance | 1 | 7525
2025-01-02 | Savings | 7 | 123375
2025-01-03 | Credit Card | 1 | 3000
2025-01-03 | Insurance | 1 | 6000"""


if __name__ == "__main__":
    with closing(load()) as connection:
        print(render(connection, GOLD))
    unittest.main()
