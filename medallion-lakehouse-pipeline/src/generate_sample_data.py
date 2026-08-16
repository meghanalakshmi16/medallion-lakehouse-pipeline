"""
Generates synthetic raw order data to simulate a vendor data feed landing
in cloud storage (e.g. S3/ADLS) before ingestion into the Bronze layer.

Intentionally includes messy real-world issues (nulls, duplicate order_ids,
inconsistent casing, out-of-range values) so the Silver-layer cleaning
logic in transform_bronze_to_silver.py has something real to do.
"""

import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

random.seed(42)

OUTPUT_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

REGIONS = ["US-EAST", "us-west", "EU-CENTRAL", "APAC", None]
CHANNELS = ["web", "mobile", "store", "partner"]
STATUSES = ["completed", "cancelled", "refunded", "pending"]

def random_date(start_days_ago=90, end_days_ago=0):
    delta = random.randint(end_days_ago, start_days_ago)
    return (datetime.utcnow() - timedelta(days=delta)).strftime("%Y-%m-%d %H:%M:%S")

def generate_rows(n=5000):
    rows = []
    order_ids_seen = set()
    for i in range(n):
        order_id = f"ORD{100000 + i}"
        # Inject ~2% duplicate order_ids to simulate upstream CDC replay
        if random.random() < 0.02 and order_ids_seen:
            order_id = random.choice(list(order_ids_seen))
        else:
            order_ids_seen.add(order_id)

        # Inject ~3% nulls in customer_id
        customer_id = f"CUST{random.randint(1, 800)}" if random.random() > 0.03 else ""

        # Inject occasional negative / absurd amounts (bad source data)
        amount = round(random.uniform(5, 500), 2)
        if random.random() < 0.01:
            amount = -amount
        if random.random() < 0.005:
            amount = 999999.99

        rows.append(
            {
                "order_id": order_id,
                "customer_id": customer_id,
                "order_ts": random_date(),
                "region": random.choice(REGIONS),
                "channel": random.choice(CHANNELS),
                "status": random.choice(STATUSES),
                "amount_usd": amount,
                "ingested_at": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
            }
        )
    return rows

def main():
    rows = generate_rows()
    out_path = OUTPUT_DIR / "orders_2026-08-09.csv"
    with open(out_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows)} raw rows to {out_path}")

if __name__ == "__main__":
    main()
