"""Synthetic UPI-like transaction generator -> Kafka.

Produces realistic-looking payment events (payee, merchant category, amount,
status) so the streaming job has something real to chew on. All data is
synthetic — no real company or customer data, ever.

Usage:
    pip install -r requirements.txt
    python producer.py [--rate 20] [--topic upi-transactions]
"""
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

MERCHANTS = [
    ("Kishore Filling Station", "Transport"),
    ("S R Petrol Pump", "Transport"),
    ("Shyam Energy Station", "Transport"),
    ("Jay Balaji Super Market", "Groceries"),
    ("Bhati Dairy Product", "Groceries"),
    ("Dimple Fancy Store", "Shopping"),
    ("Bharti Airtel", "Bills & Utilities"),
    ("City Cafe", "Food & Drink"),
    ("Metro Pharmacy", "Health"),
    ("QuickRide Cabs", "Transport"),
    ("FreshMart", "Groceries"),
    ("CloudKitchen Foods", "Food & Drink"),
]

STATUSES = ["SUCCESS"] * 92 + ["FAILED"] * 5 + ["PENDING"] * 3


def make_txn():
    merchant, category = random.choice(MERCHANTS)
    # a few big-ticket merchants dominate volume — the skew the Spark job must handle
    amount = round(random.choice([
        random.uniform(10, 500),        # everyday spends
        random.uniform(500, 5000),      # bigger shops
        random.uniform(5000, 50000),    # rare large payments
    ]), 2)
    return {
        "transaction_id": str(uuid.uuid4()),
        "event_time": datetime.now(timezone.utc).isoformat(),
        "payer_upi": f"user{random.randint(1000, 9999)}@okhdfc",
        "payee_name": merchant,
        "category": category,
        "amount": amount,
        "currency": "INR",
        "status": random.choice(STATUSES),
        "payment_mode": random.choice(["UPI", "UPI", "UPI", "CARD", "NETBANKING"]),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=int, default=20, help="events per second")
    ap.add_argument("--topic", default="upi-transactions")
    ap.add_argument("--bootstrap", default="localhost:9092")
    args = ap.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda v: json.dumps(v).encode(),
        key_serializer=lambda k: k.encode(),
    )
    print(f"producing to {args.topic} at ~{args.rate}/s — Ctrl-C to stop")
    try:
        while True:
            txn = make_txn()
            producer.send(args.topic, key=txn["transaction_id"], value=txn)
            time.sleep(1.0 / args.rate)
    except KeyboardInterrupt:
        print("\nstopped")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
