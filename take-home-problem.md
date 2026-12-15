# Take-Home Exercise — Teya Senior ML Engineer (ML Platform)

## Context

Teya processes a continuous stream of card transactions from merchants' payment terminals. Some of our models
score these transactions in real time, and their most predictive inputs are **velocity features**: aggregates
over the last few minutes of activity for the same merchant or terminal.

This exercise puts you in the shoes of the ML Engineer who owns the serving side of one of those models. We give
you a working, but flawed, service. You make it correct, run it in a container, and tell us how you would take it
to production.

Time-box: **3–4 hours**. We are not expecting a production system. We are expecting sound judgement, working
code that proves its own correctness, and an honest account of what you skipped.

You are free, and encouraged, to use AI tools (Copilot, ChatGPT, Claude, etc.). We care about your judgement,
how you steer and review what they produce, and how you explain and defend your decisions in the follow-up
interview, not whether you typed every line yourself.

---

## The Scenario

Every transaction looks like this:

```json
{
  "transaction_id": "b3f1c2e0-...",
  "merchant_id": "M-10012",
  "terminal_id": "T-1098",
  "timestamp": "2026-09-30T14:22:31.482Z",
  "amount": 42.50,
  "currency": "EUR",
  "card_scheme": "VISA",
  "status": "APPROVED",
  "mcc": "5812"
}
```

Transactions are published to the Kafka topic `transactions`, keyed by `merchant_id`. A small share of events
arrive late (clock skew, retries), up to a few minutes after their `timestamp`.

The payments gateway calls `POST /score` on the **fraud-scoring service** for every transaction, at roughly the
same time as that transaction is published to Kafka. The service answers with a fraud probability.

The model was trained by the Data Science team on traffic of about 5 events/sec. They report a test AUC around 0.83 offline, but
the scores they see coming out of the service do not line up with what the model gave them offline for the same
transactions. They are confident the model is fine and suspect the features. They are right.

---

## What we provide

- `docker-compose.yml` — a single-node Kafka (KRaft) on `localhost:9092` and a Kafka UI on `http://localhost:8080`.
- `producer.py` — publishes synthetic transactions to `transactions` (`--rate` msg/sec, default 1), including late events.
- `model.joblib` — the trained model handed over by Data Science (`{"model": sklearn pipeline, "features": [...]}`).
- `offline_features.py` — the Data Science feature definitions. `offline_features()` is **the reference definition
  of the features**: the model was trained on exactly those values.
- `transactions_sample.csv.gz` — one hour of historical transactions (with `arrival_ts`, when each one reached
  Kafka) that you can use to test against `offline_features()`.
- `service/` — the fraud-scoring service: a FastAPI app (`app.py`) and the online feature computation (`features.py`),
  fed by a Kafka consumer running in the same process.
- `requirements.txt` — pinned dependencies (Python 3.11+).

Run it with:

```bash
docker compose up -d
pip install -r requirements.txt
uvicorn service.app:app --port 8000  # start model api
python producer.py --rate 10         # publishes 10 transactions/sec to Kafka

curl -s -X POST localhost:8000/score -H 'content-type: application/json' -d '{
  "transaction_id": "t-1", "merchant_id": "M-10003", "terminal_id": "T-1042",
  "timestamp": "'"$(date -u +%Y-%m-%dT%H:%M:%S.000Z)"'", "amount": 900, "currency": "EUR",
  "card_scheme": "VISA", "mcc": "5812"}'
```

You may change anything in the kit (including `producer.py` and `docker-compose.yml`) except the feature
definitions in `offline_features.py` — if you think they are wrong, tell us why instead. Note what you changed and why in your README.

---

## Your tasks

### 1. Make the online features match the offline ones
Find out why the service's features differ from `offline_features()` and fix it. Back your fix with an
**automated test** showing that the online and offline computations produce the same features for the same
events. Tell us about any difference you could not (or think you should not) eliminate.

### 2. Containerise it
- Write a `Dockerfile` for the service and add it to `docker-compose.yml`, so `docker compose up` brings up
  everything needed to score transactions.
- Give the service meaningful health/readiness behaviour and a clean shutdown.
- Think about what happens to the features when the container restarts, and handle or document it.

### 3. Write a short `DESIGN.md` (1–2 pages)
**3a. Scale and deploy it.** In production this service must handle ~2,000 events/sec at peak, with more
merchants and terminals than here. How would you scale it, including where the feature state lives, and where
and how would you deploy it? There is no expected platform or architecture: choose what you think fits best and
explain why.

**3b. Operate it.** Briefly cover:
- how you keep online and offline features consistent over time (for this model and the next ones);
- what should be monitored in production for this service and its model, and what you would alert on;
- how you would roll out a new model version safely;
- what you deliberately skipped in this exercise and would do next.

---

## Deliverables

A git repo (zip or link) containing:
- All files of the kit, modified or not, plus your `Dockerfile` and tests.
- `README.md` — how to run the service and the tests, what you changed and why, the shortcuts you took.
- `DESIGN.md` — Task 3.
