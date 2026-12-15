"""Feeds the `transactions` Kafka topic into a `FeatureStore` on a background thread.

On start it rebuilds the feature state by replaying the last window + max lateness of the topic,
then tails it. It reports readiness (replay done, Kafka reachable, lag small) and liveness, and
stops cleanly. A fatal error ends the consumer and calls `on_fatal` (in the service: SIGTERM
itself, so the orchestrator restarts it and the restart replays).
"""

import json
import logging
import threading
import time
from collections.abc import Callable

from kafka import KafkaConsumer, TopicPartition

from service.features import RETENTION_MS, FeatureStore

logger = logging.getLogger(__name__)

LAG_CHECK_INTERVAL_S = 5.0
MAX_LAG_CHECK_AGE_S = 20.0
MAX_LAG_MESSAGES = 1_000
REQUIRED_FIELDS = ("transaction_id", "merchant_id", "terminal_id", "timestamp", "amount", "status")


def _kafka_consumer(bootstrap_servers: str) -> KafkaConsumer:
    return KafkaConsumer(
        bootstrap_servers=bootstrap_servers,
        group_id=None,  # no group, no commits: state is rebuilt from the log on every start
        enable_auto_commit=False,
        auto_offset_reset="latest",
        request_timeout_ms=10_000,
    )


class FeatureConsumer:
    """Background Kafka consumer that keeps a `FeatureStore` up to date.

    It assigns **every** partition: the topic is keyed by merchant, but terminals span merchants,
    so one instance needs all events to compute both features.
    """

    def __init__(
        self,
        store: FeatureStore,
        bootstrap_servers: str,
        topic: str,
        max_lag_messages: int = MAX_LAG_MESSAGES,
        lag_check_interval_s: float = LAG_CHECK_INTERVAL_S,
        max_lag_check_age_s: float = MAX_LAG_CHECK_AGE_S,
        on_fatal: Callable[[], None] | None = None,
        consumer_factory: Callable[[str], KafkaConsumer] = _kafka_consumer,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.store = store
        self._bootstrap_servers = bootstrap_servers
        self._topic = topic
        self._max_lag = max_lag_messages
        self._lag_check_interval_s = lag_check_interval_s
        self._max_lag_check_age_s = max_lag_check_age_s
        self._on_fatal = on_fatal
        self._consumer_factory = consumer_factory
        self._clock = clock
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="feature-consumer", daemon=True)
        self._lock = threading.Lock()
        self._backfilled = False
        self._lag: int | None = None
        self._last_lag_check: float | None = None  # monotonic
        self._error: str | None = None
        self.consumed = 0
        self.malformed = 0

    # --- lifecycle --------------------------------------------------------------------------

    def start(self) -> None:
        self._thread.start()

    def stop(self, timeout_s: float = 10.0) -> None:
        """Stop polling, close the Kafka consumer and wait for the thread."""
        self._stop.set()
        if self._thread.is_alive() and self._thread is not threading.current_thread():
            self._thread.join(timeout_s)
            if self._thread.is_alive():
                logger.warning("Feature consumer did not stop within %.1fs", timeout_s)

    def alive(self) -> bool:
        """False once the consumer has failed: the process should be restarted."""
        return self._error is None and self._thread.is_alive()

    def status(self) -> dict:
        """Readiness and counters. Ready = replay done, Kafka reachable recently, lag small."""
        with self._lock:
            age = None if self._last_lag_check is None else time.monotonic() - self._last_lag_check
            if self._error is not None or not self._thread.is_alive():
                reason = f"consumer not running: {self._error or 'stopped'}"
            elif not self._backfilled:
                reason = "replaying feature state from Kafka"
            elif age is None or age > self._max_lag_check_age_s:
                reason = "Kafka unreachable: lag not checked recently"
            elif self._lag is not None and self._lag > self._max_lag:
                reason = f"consumer lag {self._lag} > {self._max_lag}"
            else:
                reason = None
            return {
                "ready": reason is None,
                "reason": reason,
                "lag": self._lag,
                "lag_check_age_s": age,
                "consumed": self.consumed,
                "malformed": self.malformed,
                "state_size": self.store.size(),
            }

    # --- consumer thread --------------------------------------------------------------------

    def _run(self) -> None:
        consumer = None
        try:
            consumer = self._consumer_factory(self._bootstrap_servers)
            partitions = self._assign(consumer)
            if partitions is None:  # stopped while waiting for the topic
                return
            targets = consumer.end_offsets(partitions)
            logger.info("Replaying %s up to offsets %s", self._topic, targets)
            next_lag_check = 0.0
            while not self._stop.is_set():
                for records in consumer.poll(timeout_ms=500).values():
                    for record in records:
                        self._ingest(record.value)
                if not self._backfilled and all(
                    consumer.position(tp) >= end for tp, end in targets.items()
                ):
                    with self._lock:
                        self._backfilled = True
                    next_lag_check = 0.0  # replace the lag measured mid-replay right away
                    logger.info(
                        "Replay done: %d events consumed, %d held", self.consumed, self.store.size()
                    )
                if time.monotonic() >= next_lag_check:
                    next_lag_check = time.monotonic() + self._lag_check_interval_s
                    self._check_lag(consumer, partitions)
        except Exception as exc:  # noqa: BLE001 - any failure must surface in liveness
            logger.exception("Feature consumer failed")
            with self._lock:
                self._error = repr(exc)
        finally:
            if consumer is not None:
                consumer.close()
                logger.info("Kafka consumer closed")
        if self._error is not None and self._on_fatal is not None:
            self._on_fatal()

    def _assign(self, consumer: KafkaConsumer) -> list[TopicPartition] | None:
        """Assign every partition and seek to the start of the replay. None if stopped."""
        while not (ids := consumer.partitions_for_topic(self._topic)):
            logger.info("Waiting for topic %s to exist", self._topic)
            if self._stop.wait(2.0):
                return None
        partitions = [TopicPartition(self._topic, p) for p in sorted(ids)]
        consumer.assign(partitions)
        # Kafka record timestamps are the producer's send time (>= event time), so every event
        # whose event time is still within retention was sent within retention.
        since_ms = int(self._clock() * 1000) - RETENTION_MS
        offsets = consumer.offsets_for_times({tp: since_ms for tp in partitions})
        for tp in partitions:
            found = offsets.get(tp)
            if found is None:  # nothing that recent on this partition
                consumer.seek_to_end(tp)
            else:
                consumer.seek(tp, found.offset)
        return partitions

    def _check_lag(self, consumer: KafkaConsumer, partitions: list[TopicPartition]) -> None:
        try:
            ends = consumer.end_offsets(partitions)
        except Exception as exc:  # noqa: BLE001 - broker unreachable: alive, but not ready
            logger.warning("Lag check failed: %r", exc)
            return
        lag = sum(max(0, ends[tp] - consumer.position(tp)) for tp in partitions)
        with self._lock:
            self._lag = lag
            self._last_lag_check = time.monotonic()

    def _ingest(self, value: bytes) -> None:
        try:
            event = json.loads(value)
            if not isinstance(event, dict) or any(f not in event for f in REQUIRED_FIELDS):
                raise ValueError("missing fields")
            self.store.add(event)
        except (ValueError, TypeError, KeyError) as exc:
            self.malformed += 1
            logger.warning("Skipping malformed event (%r): %.200r", exc, value)
            return
        self.consumed += 1
