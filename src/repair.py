"""Durable retry queue for customer-only changes after the initial load."""
def initialize(db):
    db.executescript("""
    CREATE TABLE IF NOT EXISTS repairs(customer TEXT PRIMARY KEY);
    CREATE TABLE IF NOT EXISTS published_fact AS
        SELECT f.*, d.segment FROM fact_activity f JOIN dim_customer d USING(customer_sk);
    """)


def revise(db, customer, segment, start, interrupt=False):
    from datetime import date
    if date.fromisoformat(start).isoformat() != start or not segment.strip():
        raise ValueError("invalid revision")
    with db:
        db.execute("INSERT OR REPLACE INTO customer_changes VALUES(?,?,?)", (customer, segment, start))
        db.execute("INSERT OR IGNORE INTO repairs VALUES(?)", (customer,))
    if interrupt:
        raise RuntimeError("after dimension commit")
    return resume(db)


def resume(db):
    with db:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("""SELECT 1 FROM silver s JOIN repairs r ON s.entity=r.customer
                         LEFT JOIN fact_activity f ON f.transaction_id=s.id
                         GROUP BY s.id HAVING COUNT(f.customer_sk)<>1""").fetchone():
            raise ValueError("ambiguous mapping")
        db.execute("DELETE FROM published_fact WHERE transaction_id IN (SELECT id FROM silver JOIN repairs ON entity=customer)")
        count = db.execute("""INSERT INTO published_fact
            SELECT f.*, d.segment FROM silver s JOIN repairs r ON s.entity=r.customer
            JOIN fact_activity f ON f.transaction_id=s.id JOIN dim_customer d USING(customer_sk)""").rowcount
        db.execute("DELETE FROM repairs")
        return count
