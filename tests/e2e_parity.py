"""End-to-end parity check against a running service, Kafka and producer.py.

Not collected by pytest (it needs Kafka and a running service). Usage:

    docker compose up -d --build                 # Kafka and the service (container, :8000)
    python tests/e2e_parity.py --duration 420    # runs producer.py, then compares

(Or run the service locally: `docker compose up -d kafka kafka-init`, then
`uvicorn service.app:app --port 8000`.) Nothing else may publish to the topic during the run or
in the 5 minutes before it: the service would count those events, but this check does not read
them.

It runs producer.py for --duration seconds, reads back every event it published, scores the
recent ones through POST /score with their own timestamp, and compares the features the service
returns with offline_features() on the same events. By then every event has arrived, so they must
match exactly. Only transactions whose whole 5-minute window falls inside the run, and within
the service's retention, are compared.
"""

import argparse
import json
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import numpy as np
import pandas as pd
from kafka import KafkaConsumer, TopicPartition

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from offline_features import FEATURES, offline_features  # noqa: E402

WINDOW = pd.Timedelta(minutes=5)


def _end_offsets(consumer: KafkaConsumer, topic: str) -> dict[TopicPartition, int]:
    parts = consumer.partitions_for_topic(topic) or set()
    return consumer.end_offsets([TopicPartition(topic, p) for p in parts])


def _read(bootstrap: str, topic: str, start: dict[TopicPartition, int]) -> pd.DataFrame:
    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap,
        enable_auto_commit=False,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
    end = _end_offsets(consumer, topic)
    consumer.assign(list(end))
    for tp in end:
        consumer.seek(tp, start.get(tp, 0))
    events = []
    while any(consumer.position(tp) < end[tp] for tp in end):
        for records in consumer.poll(timeout_ms=1000).values():
            events += [r.value for r in records]
    consumer.close()
    df = pd.DataFrame(events)
    df["timestamp"] = pd.to_datetime(df["timestamp"], format="ISO8601")
    return df


def _score(url: str, event: dict) -> dict:
    body = {k: event[k] for k in
            ("transaction_id", "merchant_id", "terminal_id", "timestamp", "amount",
             "currency", "card_scheme", "mcc")}
    req = urllib.request.Request(
        f"{url}/score", json.dumps(body).encode(), {"content-type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.load(resp)["features"]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap-servers", default="localhost:9092")
    ap.add_argument("--topic", default="transactions")
    ap.add_argument("--url", default="http://localhost:8000")
    ap.add_argument("--rate", type=float, default=5)
    ap.add_argument("--duration", type=float, default=420)
    args = ap.parse_args()

    probe = KafkaConsumer(bootstrap_servers=args.bootstrap_servers)
    start = _end_offsets(probe, args.topic)
    probe.close()

    run_start = pd.Timestamp.now(tz="UTC")
    subprocess.run(
        [sys.executable, str(ROOT / "producer.py"), "--rate", str(args.rate),
         "--duration", str(args.duration), "--topic", args.topic,
         "--bootstrap-servers", args.bootstrap_servers],
        check=True, stdout=subprocess.DEVNULL,
    )
    time.sleep(3)  # let the service consume the tail

    raw = _read(args.bootstrap_servers, args.topic, start)
    events = raw.copy()
    events["timestamp_str"] = raw["timestamp"].dt.strftime("%Y-%m-%dT%H:%M:%S.%f").str[:-3] + "Z"
    expected = offline_features(events)

    newest = expected["timestamp"].max()
    eligible = expected[
        (expected["timestamp"] >= run_start + WINDOW)
        & (expected["timestamp"] >= newest - WINDOW)
    ]
    if eligible.empty:
        print("No transaction has a full window inside the run: use --duration > 300")
        return 1

    online = pd.DataFrame(
        [_score(args.url, {**row, "timestamp": row["timestamp_str"]})
         for row in eligible.to_dict("records")],
        index=eligible.index,
    )[FEATURES]
    diff = ~np.isclose(online.to_numpy(), eligible[FEATURES].to_numpy(), rtol=1e-9, atol=1e-9)
    bad = diff.any(axis=1)
    print(f"events published: {len(expected)}, compared: {len(eligible)}, mismatched: {bad.sum()}")
    if bad.any():
        print(pd.concat({"online": online[bad], "offline": eligible.loc[bad, FEATURES]}, axis=1))
        return 1
    print(eligible[FEATURES].describe().loc[["mean", "min", "max"]].round(3))
    return 0


if __name__ == "__main__":
    sys.exit(main())
