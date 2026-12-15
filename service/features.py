"""Online velocity features: an event-time store fed from Kafka by `service.consumer`.

Mirrors `offline_features.py`, the reference definition the model was trained on:
- windows are in **event time** (each event's `timestamp`), never wall-clock time;
- a transaction scored at time t sees events with timestamp in [t - window, t), like pandas
  `rolling(window, closed="left")`: the start is included, t itself (the transaction being scored
  and anything at the same millisecond) and anything later are excluded;
- late events are placed by their timestamp, wherever they arrive.
"""

import logging
import threading
from bisect import bisect_left, insort
from collections import defaultdict
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)

MERCHANT_WINDOW_MS = 5 * 60 * 1000
TERMINAL_WINDOW_MS = 60 * 1000
# How late an event may arrive and still be counted (producer.py: up to 5 minutes).
MAX_LATENESS_MS = 5 * 60 * 1000
# Why keep window + lateness (10 min) behind the newest event time seen (the "watermark"):
# a late transaction is scored with its own, older timestamp, up to MAX_LATENESS_MS behind the
# watermark, and its 5-minute window reaches back another 5 minutes from there.
RETENTION_MS = MERCHANT_WINDOW_MS + MAX_LATENESS_MS
# How often (in event time) to sweep idle keys and the dedup index.
SWEEP_EVERY_MS = 60 * 1000

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_MS = timedelta(milliseconds=1)


def to_epoch_ms(value: str | datetime) -> int:
    """Convert an ISO-8601 timestamp (e.g. "2026-09-30T14:22:31.482Z") or datetime to epoch ms.

    Integer milliseconds keep window boundaries and equal timestamps exact. Naive datetimes are
    taken as UTC.
    """
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return (value - _EPOCH) // _MS


class FeatureStore:
    """In-memory event-time windows per merchant and per terminal.

    Each key holds its events sorted by (timestamp, transaction_id), so out-of-order inserts and
    eviction are both correct. Queries are pure functions of `as_of`; the wall clock is never read.
    """

    def __init__(self, retention_ms: int = RETENTION_MS) -> None:
        """
        Args:
            retention_ms: How far behind the newest event time state is kept. Tests raise it to
                hold a whole hour at once; the service always uses the default.
        """
        self._retention_ms = retention_ms
        self._lock = threading.Lock()
        # merchant_id -> sorted [(ts_ms, transaction_id, amount, declined)]
        self._merchant: dict[str, list] = defaultdict(list)
        # terminal_id -> sorted [(ts_ms, transaction_id)]
        self._terminal: dict[str, list] = defaultdict(list)
        self._seen: dict[str, int] = {}  # transaction_id -> ts_ms, for de-duplication
        self._watermark = None  # newest event time seen, in ms
        self._last_sweep = None

    def add(self, event: dict) -> None:
        """Record a transaction consumed from Kafka.

        Args:
            event: A transaction as published by producer.py.
        """
        ts = to_epoch_ms(event["timestamp"])
        txn_id = event["transaction_id"]
        # Parse every field before touching state: a malformed event must leave no trace, or a
        # later valid redelivery of the same transaction would be ignored as a duplicate.
        merchant_entry = (ts, txn_id, float(event["amount"]), event["status"] == "DECLINED")
        terminal_entry = (ts, txn_id)
        merchant_id, terminal_id = event["merchant_id"], event["terminal_id"]
        with self._lock:
            if txn_id in self._seen:
                return  # redelivery or retry: count each transaction once, like offline
            if self._watermark is not None and ts < self._watermark - self._retention_ms:
                logger.warning(
                    "Dropping event %s: older than the %d ms of state kept",
                    txn_id,
                    self._retention_ms,
                )
                return
            insort(self._merchant[merchant_id], merchant_entry)
            insort(self._terminal[terminal_id], terminal_entry)
            self._seen[txn_id] = ts
            if self._watermark is None or ts > self._watermark:
                self._watermark = ts
            self._evict(self._merchant[merchant_id])
            self._evict(self._terminal[terminal_id])
            if self._last_sweep is None or self._watermark - self._last_sweep >= SWEEP_EVERY_MS:
                self._sweep()

    def get(self, merchant_id: str, terminal_id: str, as_of: str | datetime) -> dict:
        """Return the velocity features of a transaction at `as_of`, its event timestamp.

        Args:
            merchant_id: Merchant of the transaction being scored.
            terminal_id: Terminal of the transaction being scored.
            as_of: The scored transaction's `timestamp`.

        Returns:
            Feature name to value, matching the names the model was trained on (except `amount`).
        """
        t = to_epoch_ms(as_of)
        with self._lock:
            merchant = self._window(self._merchant.get(merchant_id, []), t, MERCHANT_WINDOW_MS)
            terminal = self._window(self._terminal.get(terminal_id, []), t, TERMINAL_WINDOW_MS)
            count = len(merchant)
            declined = sum(1 for e in merchant if e[3])
            return {
                "merchant_txn_count_5m": float(count),
                "merchant_amount_sum_5m": float(sum(e[2] for e in merchant)),
                "merchant_decline_rate_5m": declined / count if count else 0.0,
                "terminal_txn_count_1m": float(len(terminal)),
            }

    def can_serve(self, as_of: str | datetime) -> bool:
        """Whether the full windows of a transaction at `as_of` are still held in state.

        False when `as_of` is more than MAX_LATENESS_MS behind the newest event seen: part of
        its 5-minute window has been evicted, so its features would be too low.
        """
        with self._lock:
            return self._watermark is None or to_epoch_ms(as_of) >= self._watermark - MAX_LATENESS_MS

    def size(self) -> int:
        """Number of transactions held in state."""
        with self._lock:
            return len(self._seen)

    @staticmethod
    def _window(entries: list, t: int, window_ms: int) -> list:
        """Entries with timestamp in [t - window_ms, t)."""
        lo = bisect_left(entries, t - window_ms, key=lambda e: e[0])
        hi = bisect_left(entries, t, key=lambda e: e[0])
        return entries[lo:hi]

    def _evict(self, entries: list) -> None:
        cutoff = self._watermark - self._retention_ms
        n = bisect_left(entries, cutoff, key=lambda e: e[0])
        if n:
            del entries[:n]

    def _sweep(self) -> None:
        """Evict from every key, so idle merchants/terminals do not hold state forever."""
        for index in (self._merchant, self._terminal):
            for key in list(index):
                self._evict(index[key])
                if not index[key]:
                    del index[key]
        cutoff = self._watermark - self._retention_ms
        self._seen = {k: ts for k, ts in self._seen.items() if ts >= cutoff}
        self._last_sweep = self._watermark

