"""The HTTP layer: /score parity with offline, readiness gating, liveness and shutdown.

No Kafka: the app gets a stub feed wrapping a real FeatureStore.
"""

import joblib
import numpy as np
import pandas as pd
import pytest
from starlette.testclient import TestClient

from offline_features import FEATURES
from service.app import create_app
from service.features import FeatureStore
from tests.conftest import ROOT, to_event


class StubFeed:
    def __init__(self, store: FeatureStore | None = None, ready: bool = True) -> None:
        self.store = store or FeatureStore()
        self.ready = ready
        self.is_alive = True
        self.started = 0
        self.stopped = 0

    def start(self) -> None:
        self.started += 1

    def stop(self, timeout_s: float = 10.0) -> None:
        self.stopped += 1

    def alive(self) -> bool:
        return self.is_alive

    def status(self) -> dict:
        return {"ready": self.ready, "reason": None if self.ready else "replaying"}


def _request(row) -> dict:
    body = to_event(row)
    del body["status"]  # the gateway does not know it yet
    return body


@pytest.fixture(scope="module")
def filled_store(expected) -> FeatureStore:
    store = FeatureStore()
    for row in expected.itertuples(index=False):  # event-time order: every event has arrived
        store.add(to_event(row))
    return store


def test_score_returns_offline_features_and_offline_score(expected, filled_store):
    artifact = joblib.load(ROOT / "model.joblib")
    # The store keeps window + lateness behind its newest event: score the last 5 minutes,
    # every 5th transaction (~300 requests).
    recent = expected[expected.timestamp >= expected.timestamp.max() - pd.Timedelta(minutes=5)]
    recent = recent.iloc[::5]
    with TestClient(create_app(feed=StubFeed(filled_store))) as client:
        responses = [client.post("/score", json=_request(r)) for r in recent.itertuples(index=False)]
    assert all(r.status_code == 200 for r in responses)
    online = pd.DataFrame([r.json()["features"] for r in responses], index=recent.index)[FEATURES]
    np.testing.assert_allclose(online, recent[FEATURES], rtol=1e-9, atol=1e-9)
    offline_scores = artifact["model"].predict_proba(recent[artifact["features"]])[:, 1]
    np.testing.assert_allclose([r.json()["score"] for r in responses], offline_scores, rtol=1e-12)
    assert {r.json()["model_version"] for r in responses} == {"model.joblib"}


def test_not_ready_refuses_scoring(expected):
    feed = StubFeed(ready=False)
    row = next(expected.itertuples(index=False))
    with TestClient(create_app(feed=feed)) as client:
        assert client.get("/health/ready").status_code == 503
        r = client.post("/score", json=_request(row))
        assert r.status_code == 503
        assert r.headers["retry-after"] == "5"
        assert r.json()["detail"] == "replaying"
        assert client.get("/health/live").status_code == 200  # not ready, but not dead

        feed.ready = True
        assert client.get("/health/ready").status_code == 200
        assert client.post("/score", json=_request(row)).status_code == 200


def test_dead_consumer_fails_liveness():
    feed = StubFeed()
    with TestClient(create_app(feed=feed)) as client:
        assert client.get("/health/live").status_code == 200
        feed.is_alive = False
        assert client.get("/health/live").status_code == 500
        assert client.get("/health").status_code == 500


def test_invalid_timestamp_is_rejected(expected):
    body = _request(next(expected.itertuples(index=False)))
    body["timestamp"] = "yesterday"
    with TestClient(create_app(feed=StubFeed())) as client:
        assert client.post("/score", json=body).status_code == 422


def test_lifespan_starts_and_stops_the_feed_once():
    feed = StubFeed()
    with TestClient(create_app(feed=feed)):
        assert (feed.started, feed.stopped) == (1, 0)
    assert (feed.started, feed.stopped) == (1, 1)


def test_timestamp_too_far_behind_is_rejected(expected, filled_store):
    """Its window is partly evicted, so scoring it would use too-low features: refuse."""
    row = expected.iloc[-1]
    old = row.copy()
    old["timestamp"] = row.timestamp - pd.Timedelta(minutes=6)
    with TestClient(create_app(feed=StubFeed(filled_store))) as client:
        r = client.post("/score", json=_request(old))
        assert r.status_code == 422
        assert "too far behind" in r.json()["detail"]
        edge = row.copy()
        edge["timestamp"] = row.timestamp - pd.Timedelta(minutes=5)  # still fully held
        assert client.post("/score", json=_request(edge)).status_code == 200
