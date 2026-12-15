"""FeatureConsumer against an in-memory fake of kafka-python's KafkaConsumer."""

import json
import threading
import time
from collections import namedtuple
from datetime import datetime, timedelta, timezone

from kafka import TopicPartition

from service.consumer import FeatureConsumer
from service.features import RETENTION_MS, FeatureStore

TOPIC = "transactions"
NOW = datetime(2026, 9, 30, 12, 0, tzinfo=timezone.utc)
Record = namedtuple("Record", "offset timestamp value")
Found = namedtuple("Found", "offset timestamp")


def _event(txn_id: str, at: datetime, **overrides) -> bytes:
    event = {
        "transaction_id": txn_id, "merchant_id": "M", "terminal_id": "T",
        "timestamp": at.isoformat().replace("+00:00", "Z"), "amount": 10.0,
        "status": "APPROVED", **overrides,
    }
    return json.dumps(event).encode()


class FakeKafka:
    """Partitions of (send-time ms, value) records; poll returns everything after the position."""

    def __init__(self, partitions: dict[int, list[tuple[datetime, bytes]]]) -> None:
        self.log = {
            TopicPartition(TOPIC, p): [
                Record(i, int(sent.timestamp() * 1000), v) for i, (sent, v) in enumerate(recs)
            ]
            for p, recs in partitions.items()
        }
        self.pos: dict[TopicPartition, int] = {}
        self.fail_end_offsets = False
        self.fail_poll: Exception | None = None
        self.closed = threading.Event()

    def partitions_for_topic(self, topic):
        return {tp.partition for tp in self.log} if topic == TOPIC else None

    def assign(self, partitions):
        self.pos = {tp: 0 for tp in partitions}

    def offsets_for_times(self, query):
        out = {}
        for tp, since in query.items():
            hit = next((r for r in self.log[tp] if r.timestamp >= since), None)
            out[tp] = None if hit is None else Found(hit.offset, hit.timestamp)
        return out

    def seek(self, tp, offset):
        self.pos[tp] = offset

    def seek_to_end(self, tp):
        self.pos[tp] = len(self.log[tp])

    def end_offsets(self, partitions):
        if self.fail_end_offsets:
            raise TimeoutError("broker unreachable")
        return {tp: len(self.log[tp]) for tp in partitions}

    def position(self, tp):
        return self.pos[tp]

    def poll(self, timeout_ms=0):
        if self.fail_poll:
            raise self.fail_poll
        out = {}
        for tp, p in self.pos.items():
            if p < len(self.log[tp]):
                out[tp] = self.log[tp][p:]
                self.pos[tp] = len(self.log[tp])
        if not out:
            time.sleep(0.01)
        return out

    def close(self):
        self.closed.set()


def _wait(condition, timeout_s=3.0):
    deadline = time.monotonic() + timeout_s
    while not condition():
        assert time.monotonic() < deadline, "condition not met in time"
        time.sleep(0.01)


def _consumer(fake: FakeKafka, **kwargs) -> FeatureConsumer:
    return FeatureConsumer(
        FeatureStore(), "unused:9092", TOPIC,
        consumer_factory=lambda _: fake, clock=lambda: NOW.timestamp(), **kwargs,
    )


def test_replays_only_the_retention_window_then_becomes_ready():
    old = NOW - timedelta(milliseconds=RETENTION_MS + 60_000)
    recent = NOW - timedelta(minutes=2)
    fake = FakeKafka({
        0: [(old, _event("old", old)), (recent, _event("a", recent))],
        1: [(recent, _event("b", recent - timedelta(minutes=1)))],  # sent recently, late event
    })
    feed = _consumer(fake)
    feed.start()
    try:
        _wait(lambda: feed.status()["ready"])
        status = feed.status()
        assert (status["consumed"], status["lag"]) == (2, 0)
        assert feed.store.get("M", "T", as_of=NOW)["merchant_txn_count_5m"] == 2.0
    finally:
        feed.stop()
    assert fake.closed.is_set()
    assert not feed.alive()


def test_malformed_records_are_skipped_and_counted():
    sent = NOW - timedelta(seconds=30)
    fake = FakeKafka({0: [
        (sent, b"not json"),
        (sent, json.dumps({"transaction_id": "x"}).encode()),
        (sent, _event("bad-ts", sent, timestamp="yesterday")),
        (sent, _event("ok", sent)),
    ]})
    feed = _consumer(fake)
    feed.start()
    try:
        _wait(lambda: feed.status()["ready"])
        assert (feed.status()["consumed"], feed.status()["malformed"]) == (1, 3)
        assert feed.alive()
    finally:
        feed.stop()


def test_unreachable_kafka_makes_it_not_ready_but_alive():
    fake = FakeKafka({0: []})
    feed = _consumer(fake, lag_check_interval_s=0.05, max_lag_check_age_s=0.2)
    feed.start()
    try:
        _wait(lambda: feed.status()["ready"])
        fake.fail_end_offsets = True
        _wait(lambda: feed.status()["reason"] == "Kafka unreachable: lag not checked recently")
        assert feed.alive()
        fake.fail_end_offsets = False
        _wait(lambda: feed.status()["ready"])
    finally:
        feed.stop()


def test_large_lag_makes_it_not_ready():
    fake = FakeKafka({0: []})
    feed = _consumer(fake, max_lag_messages=0, lag_check_interval_s=0.05)
    feed.start()
    try:
        _wait(lambda: feed.status()["ready"])
        # Appear behind: the log grows but polls stop returning anything.
        tp = TopicPartition(TOPIC, 0)
        fake.poll = lambda timeout_ms=0: (time.sleep(0.01), {})[1]
        fake.log[tp].append(Record(0, 0, _event("z", NOW)))
        _wait(lambda: (feed.status()["reason"] or "").startswith("consumer lag 1"))
    finally:
        feed.stop()


def test_fatal_error_fails_liveness_closes_and_calls_on_fatal():
    fake = FakeKafka({0: []})
    fatal = threading.Event()
    feed = _consumer(fake, on_fatal=fatal.set)
    feed.start()
    _wait(lambda: feed.status()["ready"])
    fake.fail_poll = RuntimeError("boom")
    assert fatal.wait(3)
    assert not feed.alive()
    assert not feed.status()["ready"]
    assert fake.closed.is_set()


def test_stop_while_waiting_for_the_topic():
    fake = FakeKafka({})
    feed = _consumer(fake)
    feed.start()
    time.sleep(0.05)
    assert feed.status()["reason"] == "replaying feature state from Kafka"
    feed.stop(timeout_s=5)
    assert fake.closed.is_set()
