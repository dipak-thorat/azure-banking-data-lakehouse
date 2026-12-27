"""Point-in-time customer segments for the synthetic banking demo."""
import csv
from local_etl import ROOT, connect, run


def build_history(db):
    db.execute("""CREATE TABLE customer_changes (
        customer_id TEXT, segment TEXT, valid_from TEXT,
        PRIMARY KEY (customer_id, valid_from))""")
    with (ROOT / 'data/customer_changes.csv').open() as source:
        rows = csv.reader(source)
        next(rows)
        db.executemany('INSERT INTO customer_changes VALUES (?,?,?)', rows)
    db.executescript((ROOT / 'sql/customer_history.sql').read_text())


if __name__ == '__main__':
    with connect(':memory:') as db:
        for name in ('full', 'incremental'):
            run(db, ROOT / f'data/{name}.csv')
        build_history(db)
        for row in db.execute('SELECT * FROM masked_activity ORDER BY business_date, id'):
            print(*row)
