#!/usr/bin/env python3
"""
Synthetic transaction event producer for the Kafka take-home starter kit.

Publishes JSON transaction events to a Kafka topic at a configurable rate,
occasionally emitting a late/out-of-order event to mimic real-world clock
skew and retries. Not part of the candidate's deliverable - this is provided
so you can focus on consuming, storing, and querying the stream.

Usage:
    python producer.py --rate 1
    python producer.py --rate 500 --duration 60
    python producer.py --help
"""

import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

MERCHANT_IDS = [f"M-{10000 + i}" for i in range(25)]
TERMINAL_IDS = [f"T-{1000 + i}" for i in range(200)]
CARD_SCHEMES = ["VISA", "MASTERCARD", "AMEX", "DISCOVER"]
CURRENCIES = ["EUR", "GBP", "USD"]
MCCS = ["5812", "5411", "5999", "4111", "5732", "7011"]
# Weighted so most transactions are approved, like a real payment flow.
STATUSES = ["APPROVED"] * 9 + ["DECLINED"]

LATE_EVENT_PROBABILITY = 0.03
LATE_EVENT_MAX_DELAY = timedelta(minutes=5)


def build_event() -> dict:
    now = datetime.now(timezone.utc)
    timestamp = now
    if random.random() < LATE_EVENT_PROBABILITY:
        timestamp = now - timedelta(
            seconds=random.randint(1, int(LATE_EVENT_MAX_DELAY.total_seconds()))
        )

    return {
        "transaction_id": str(uuid.uuid4()),
        "merchant_id": random.choice(MERCHANT_IDS),
        "terminal_id": random.choice(TERMINAL_IDS),
        "timestamp": timestamp.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "amount": round(random.uniform(1.0, 500.0), 2),
        "currency": random.choice(CURRENCIES),
        "card_scheme": random.choice(CARD_SCHEMES),
        "status": random.choice(STATUSES),
        "mcc": random.choice(MCCS),
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092",
        help="Kafka bootstrap servers (default: localhost:9092)",
    )
    parser.add_argument(
        "--topic",
        default="transactions",
        help="Kafka topic to publish to (default: transactions)",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=1.0,
        help="Target throughput in messages/sec (default: 1)",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=None,
        help="Stop after this many seconds (default: run forever)",
    )
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        linger_ms=50,
    )

    interval = 1.0 / args.rate if args.rate > 0 else 0
    start = time.monotonic()
    sent = 0

    print(
        f"Producing to '{args.topic}' on {args.bootstrap_servers} at {args.rate} msg/sec (Ctrl+C to stop)"
    )
    try:
        while args.duration is None or (time.monotonic() - start) < args.duration:
            tick = time.monotonic()
            event = build_event()
            producer.send(args.topic, key=event["merchant_id"], value=event)
            sent += 1
            if sent % 50 == 0 or args.rate <= 2:
                print(f"[{sent}] {event}")

            elapsed = time.monotonic() - tick
            if interval > elapsed:
                time.sleep(interval - elapsed)
    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.flush()
        producer.close()
        print(f"Done. Sent {sent} events.")


if __name__ == "__main__":
    main()
