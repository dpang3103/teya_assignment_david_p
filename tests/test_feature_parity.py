"""Online (service.features.FeatureStore) vs offline (offline_features.py) feature parity.

The online store is driven exactly as the service drives it: every event is `add`ed as it is
consumed from Kafka, and a transaction is scored with `get(..., as_of=its timestamp)` when the
gateway calls /score, roughly when that same transaction reaches Kafka.
"""

from datetime import datetime, timedelta, timezone

import joblib
import numpy as np
import pandas as pd
import pytest

from offline_features import FEATURES
from service.features import FeatureStore
from tests.conftest import ROOT, to_event

VELOCITY = [f for f in FEATURES if f != "amount"]


def _replay(expected: pd.DataFrame, order: list[str]) -> pd.DataFrame:
    """Replay events in `order`: score each one, then consume it. Returns online features."""
    store = FeatureStore()
    rows = {}
    for row in expected.loc[order].itertuples(index=False):
        rows[row.transaction_id] = store.get(
            row.merchant_id, row.terminal_id, as_of=row.timestamp
        )
        store.add(to_event(row))
    return pd.DataFrame.from_dict(rows, orient="index")[VELOCITY]


def _mismatched(online: pd.DataFrame, expected: pd.DataFrame) -> pd.Index:
    ref = expected.loc[online.index, VELOCITY]
    ok = np.isclose(online.to_numpy(), ref.to_numpy(), rtol=1e-9, atol=1e-9).all(axis=1)
    return online.index[~ok]


def test_parity_when_events_arrive_in_event_time_order(expected):
    """No late events: online must equal offline exactly, for every transaction."""
    online = _replay(expected, list(expected.index))  # already sorted by timestamp
    assert list(_mismatched(online, expected)) == []


def _not_yet_arrived(expected: pd.DataFrame, order: list[str]) -> pd.Series:
    """Per transaction: does its offline window hold an event that arrived after it?

    Those are the transactions an online service cannot score like offline: the event was not in
    Kafka yet when /score was called.
    """
    position = pd.Series(range(len(order)), index=order)
    ts = (expected.timestamp - pd.Timestamp(0, tz=expected.timestamp.dt.tz)) // pd.Timedelta("1ms")
    window_ms = {"merchant_id": 5 * 60 * 1000, "terminal_id": 60 * 1000}
    result = pd.Series(False, index=expected.index)
    for key, window in window_ms.items():
        for _, group in expected.groupby(key):
            times = ts.loc[group.index].to_numpy()  # sorted: expected is sorted by timestamp
            pos = position.loc[group.index].to_numpy()
            lo = np.searchsorted(times, times - window, side="left")
            hi = np.searchsorted(times, times, side="left")
            late = np.array([(pos[a:b] > p).any() for a, b, p in zip(lo, hi, pos)], dtype=bool)
            result.loc[group.index] |= late
    return result


def test_parity_with_real_arrival_order(expected):
    """Replay in arrival order, as Kafka delivers it.

    A transaction differs from offline **if and only if** its window holds an event that had not
    arrived when it was scored (a late event). Both directions are checked: every difference is
    explained, and every missing event shows up.
    """
    order = list(expected.sort_values("arrival_ts", kind="stable").index)
    online = _replay(expected, order)

    bad = _mismatched(online, expected)
    missing = _not_yet_arrived(expected, order)
    assert set(bad) == set(missing[missing].index)

    # A not-yet-arrived event can only be missing, never extra: online counts never exceed offline.
    ref = expected.loc[online.index]
    assert (online.merchant_txn_count_5m <= ref.merchant_txn_count_5m).all()
    assert (online.terminal_txn_count_1m <= ref.terminal_txn_count_1m).all()

    # Effect on what matters, the model's score. These are the numbers quoted in the README.
    artifact = joblib.load(ROOT / "model.joblib")
    model, cols = artifact["model"], artifact["features"]
    online_x = online.assign(amount=ref["amount"])[cols]
    delta = np.abs(model.predict_proba(online_x)[:, 1] - model.predict_proba(ref[cols])[:, 1])
    gap = (ref.merchant_txn_count_5m - online.merchant_txn_count_5m)[bad]
    print(
        f"\n[arrival-order replay] rows with any feature different: {len(bad) / len(expected):.1%}"
        f"; merchant count missing (median/max): {gap.median():.0f}/{gap.max():.0f}"
        f"; |score diff| median={np.median(delta):.1e} p99={np.quantile(delta, 0.99):.3f}"
        f" max={delta.max():.3f}"
    )
    assert np.quantile(delta, 0.99) < 0.01
    assert delta.max() < 0.1


def test_parity_does_not_depend_on_arrival_order(expected):
    """Insert the whole hour in random order, then score: online still equals offline exactly.

    Late events are slotted in by event time, so the order the consumer sees them in does not
    matter once they have arrived. Retention is raised so the whole hour is held at once.
    """
    store = FeatureStore(retention_ms=2 * 60 * 60 * 1000)
    shuffled = expected.sample(frac=1.0, random_state=0)
    for row in shuffled.itertuples(index=False):
        store.add(to_event(row))
    rows = {
        row.transaction_id: store.get(row.merchant_id, row.terminal_id, as_of=row.timestamp)
        for row in expected.itertuples(index=False)
    }
    online = pd.DataFrame.from_dict(rows, orient="index")[VELOCITY]
    assert list(_mismatched(online, expected)) == []


# --- edge cases on hand-built events -------------------------------------------------------

T0 = datetime(2026, 9, 30, 12, 0, tzinfo=timezone.utc)


def _event(txn_id, at, merchant="M", terminal="T", amount=10.0, status="APPROVED"):
    return {
        "transaction_id": txn_id,
        "merchant_id": merchant,
        "terminal_id": terminal,
        "timestamp": at.isoformat().replace("+00:00", "Z"),
        "amount": amount,
        "status": status,
    }


def test_window_start_is_inclusive_and_end_exclusive():
    store = FeatureStore()
    store.add(_event("a", T0))  # exactly t - 5m: counted
    store.add(_event("b", T0 + timedelta(minutes=5)))  # same ts as scored txn: not counted
    f = store.get("M", "T", as_of=T0 + timedelta(minutes=5))
    assert f["merchant_txn_count_5m"] == 1.0
    assert f["terminal_txn_count_1m"] == 0.0  # "a" is 5m old, outside the 1m window


def test_current_transaction_is_not_counted_even_if_consumed_first():
    store = FeatureStore()
    store.add(_event("self", T0, amount=900.0, status="DECLINED"))
    f = store.get("M", "T", as_of=T0)
    assert f == {
        "merchant_txn_count_5m": 0.0,
        "merchant_amount_sum_5m": 0.0,
        "merchant_decline_rate_5m": 0.0,
        "terminal_txn_count_1m": 0.0,
    }


def test_late_event_is_counted_in_its_event_time_window():
    store = FeatureStore()
    store.add(_event("on-time", T0 + timedelta(seconds=50)))
    store.add(_event("late", T0 + timedelta(seconds=10), status="DECLINED"))
    f = store.get("M", "T", as_of=T0 + timedelta(seconds=60))
    assert f["terminal_txn_count_1m"] == 2.0
    assert f["merchant_decline_rate_5m"] == 0.5
    # 1m after the late event, only it has left the terminal window.
    f = store.get("M", "T", as_of=T0 + timedelta(seconds=70, milliseconds=1))
    assert f["terminal_txn_count_1m"] == 1.0


def test_old_events_are_evicted_once_past_window_plus_lateness():
    store = FeatureStore()
    store.add(_event("old", T0))
    store.add(_event("new", T0 + timedelta(minutes=11)))  # watermark moves past 5m + 5m
    assert store.size() == 1


def test_duplicate_delivery_is_counted_once():
    store = FeatureStore()
    store.add(_event("a", T0, amount=5.0))
    store.add(_event("a", T0, amount=5.0))
    f = store.get("M", "T", as_of=T0 + timedelta(seconds=1))
    assert f["merchant_txn_count_5m"] == 1.0
    assert f["merchant_amount_sum_5m"] == 5.0


def test_malformed_event_does_not_block_a_valid_redelivery():
    store = FeatureStore()
    with pytest.raises(ValueError):
        store.add(_event("a", T0, amount="not-a-number"))
    assert store.size() == 0
    store.add(_event("a", T0, amount=5.0))
    f = store.get("M", "T", as_of=T0 + timedelta(seconds=1))
    assert f["merchant_txn_count_5m"] == 1.0
    assert f["merchant_amount_sum_5m"] == 5.0
