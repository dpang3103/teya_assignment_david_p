# Fraud-scoring service: take-home

**In short**
- **What was wrong:** the service computed features by *wall-clock time when it read each event*.
  The model was trained on features by *each event's own timestamp*, with the scored transaction
  excluded. It also counted the transaction being scored, mis-handled late events, and lost all
  state on restart.
- **What is proven:** the fixed service gives **exactly** the offline features on all 18,258
  sample rows (automated tests). A separate live check, run by hand, gives the same result
  through the real `/score` endpoint on fresh events from Kafka.
- **What remains:** offline features use hindsight. They include late events that had not yet
  arrived when the transaction was scored. No live service can see those. The fix belongs on the
  training side (see [Limits and next steps](#limits-and-next-steps)).

## Running it

```bash
docker compose up -d --build     # Kafka (:9092), Kafka UI (:8080), topic init, fraud-scoring (:8000)
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt -c constraints.txt
python producer.py --rate 5      # from the host; the model was trained on ~5 events/s

curl -s localhost:8000/health/ready
curl -s -X POST localhost:8000/score -H 'content-type: application/json' -d '{
  "transaction_id": "t-1", "merchant_id": "M-10003", "terminal_id": "T-1042",
  "timestamp": "'"$(date -u +%Y-%m-%dT%H:%M:%S.000Z)"'", "amount": 900, "currency": "EUR",
  "card_scheme": "VISA", "mcc": "5812"}'

pytest -q -s                                # all tests, no Kafka needed (a few seconds)
python tests/e2e_parity.py --duration 420   # live check against the running service and Kafka
```

Without the service container: start only Kafka (`docker compose up -d kafka kafka-init`), then
`uvicorn service.app:app --port 8000`. Use one worker only, because the feature state lives in
the process.

## Changes to the kit

| File | Change |
|---|---|
| `service/features.py` | Rewritten: event-time `FeatureStore` (Task 1) |
| `service/consumer.py` | New: `FeatureConsumer`, the Kafka reader. Replaces `consume()`, rebuilds state on start, reports readiness (Task 2) |
| `service/app.py` | Uses the transaction's timestamp. Adds health endpoints, 503 when not ready, `model_version` in responses, and a `create_app()` factory so tests can inject a fake feed |
| `docker-compose.yml` | Added `kafka-init` (creates the topic) and `fraud-scoring` |
| `Dockerfile`, `.dockerignore`, `.gitignore` | New |
| `requirements-dev.txt`, `constraints.txt`, `pytest.ini` | New: test dependencies, exact versions (the model is a pickle and must load with the libraries it was tested with), pytest config |
| `tests/`, `README.md`, `DESIGN.md` | New |
| `offline_features.py`, `producer.py`, `model.joblib`, `requirements.txt`, sample data | **Unchanged** |

---

## Task 1: online/offline feature parity

### What was wrong

For a transaction at time `t`, `offline_features()` aggregates the same merchant's (or
terminal's) events whose **own timestamp** falls in `[t − window, t)`. That is pandas
`rolling(closed="left")`: the window start is included, and `t` itself is excluded, so the
transaction never counts itself. The online service differed in five ways:

| # | Offline (reference) | Online, before | Effect |
|---|---|---|---|
| 1 | Uses each event's `timestamp` | Used `time.time()` when the consumer read the event | Late events and Kafka delay land in the wrong windows |
| 2 | Window ends at the scored transaction's `timestamp` | Ended at the wall-clock time of the request; `txn.timestamp` was never used | Features depend on when the request is served |
| 3 | Window end excluded | No end: everything consumed so far counted | A transaction counted **itself** whenever Kafka delivered it before `/score` ran |
| 4 | Late events counted at their own timestamp | Assumed events arrive in time order | Out-of-order events break eviction |
| 5 | Each transaction once | No de-duplication | Redeliveries double-count |

Keys, window lengths and the formulas already matched.

### The fix

- **`FeatureStore` works only in event time.** It never reads the clock.
  - Each merchant and terminal keeps its events **sorted by timestamp**, so a late event slots in
    at the right place.
  - `get(..., as_of=txn.timestamp)` takes the slice `[as_of − window, as_of)` by binary search:
    exactly the `closed="left"` rule.
  - Timestamps are whole milliseconds, so edges and ties compare exactly.
  - Duplicate `transaction_id`s are ignored.
- **Old state is removed by event time.** The store tracks the newest event time seen (the
  *watermark*) and keeps 10 minutes behind it. A late transaction (up to 5 min late) is scored
  with its own older timestamp, and its 5-minute window reaches back another 5. So 10 minutes is
  the most any request can need.
- **`/score` passes the transaction's timestamp.** It returns 422 for a malformed timestamp, or
  one more than 5 minutes behind the watermark. That 5-minute limit leaves no margin: a
  transaction almost exactly 5 minutes late can be refused if a newer event was consumed before
  it was scored. This is rare, and a small margin would fix it (not done).

### How it is proven

| Test | What it shows |
|---|---|
| `test_feature_parity.py`: event-time order | Online **=** offline on all 18,258 sample rows |
| `test_feature_parity.py`: arrival order | Replays the sample in the order events reached Kafka, the way the service sees it. A row differs **if and only if** its window holds a late event that had not arrived yet: every difference is explained, and every missing event shows up. Online counts are never higher than offline. It also prints and bounds the effect on the model score |
| `test_feature_parity.py`: shuffled order | Inserts the whole hour in random order, then scores: online **=** offline on every row. Arrival order does not matter once events have arrived |
| `test_feature_parity.py`: edge cases | Window start included, end excluded; no self-counting; late events; eviction; duplicates; a malformed event leaves no state |
| `test_app.py` | Through HTTP: `/score` returns the offline features **and** the offline model score. Also covers readiness, liveness, bad timestamps and shutdown |
| `test_consumer.py` | The Kafka reader against a fake Kafka: replay window, malformed messages, outages, fatal errors |
| `tests/e2e_parity.py` (run by hand) | Live: producer, Kafka and the container. **0 mismatches** on several hundred recent transactions per run, including a run with a restart in the middle. Nothing else may publish to the topic during the run or in the 5 minutes before it: the service would count those events, but the check does not read them |

The parity tests fail against the original `features.py`.

### The differences that remain

1. **Late events that had not arrived yet.** Offline features include late events that reached
   Kafka *after* the transaction was scored. No synchronous scoring service can see those: the
   model was trained on information it will never have in production. Replaying the sample in
   arrival order, about **60% of rows** differ. Typically one event is missing from a merchant's
   ~60 in five minutes, and the **model score barely moves** (99% of scores change by less than
   0.01). The high share comes from 3% of events being up to 5 minutes late, which touches most
   5-minute windows. Online only ever *misses* events, never adds them.
2. **Ingestion delay.** The gateway calls `/score` at about the time the transaction is published,
   so the events published just before it may still be on their way: the producer batches for
   up to 50 ms (`linger_ms`), then the consumer has to fetch them. A transaction can therefore
   miss the last few tens of milliseconds of its window. This is the same kind of gap as item 1,
   just much smaller, and the replay tests do not model it (they consume every earlier event
   before scoring). Mitigations, not built: a shorter `linger_ms`, or letting `/score` wait a few
   milliseconds until the consumer has reached the transaction's timestamp. In production the
   event-to-store delay is monitored (see DESIGN.md).

---

## Task 2: container, health, shutdown, restarts

### Endpoints

| Endpoint | OK when | Otherwise |
|---|---|---|
| `GET /health/live` (also `/health`) | The Kafka reader is running | **500**: it cannot recover by itself |
| `GET /health/ready` | The model is loaded **and** state is rebuilt **and** Kafka answered in the last 20 s **and** lag ≤ 1000 messages | **503**, with the reason in the body |
| `POST /score` | Ready | **503** with the reason (`Retry-After: 5`) |

- **Fail closed.** When the features would be incomplete, `/score` refuses. Scoring on velocity
  features that are too low would make fraud look quiet. The payment gateway owns the fallback.
  This is a product choice; the alternative is to score with a `degraded` flag.
- **Readiness asks Kafka for its latest offsets every 5 s.** It does not use `poll()`, because
  `poll()` returns nothing both when Kafka is down and when there is simply no traffic.
- **Who restarts it.** Docker's healthcheck uses readiness, but Docker does **not** restart a
  container just because it is unhealthy. So the service restarts itself: on a fatal error the
  reader stops, liveness fails, and the process sends itself SIGTERM. It shuts down cleanly, and
  `restart: unless-stopped` brings it back. A restart always rebuilds a known-good state, which
  is simpler than retrying inside the process. Without a supervisor (plain `uvicorn`) the
  process just exits. (On Kubernetes, the liveness probe would do the restarting.)

### Restarts: rebuilding the features

The state is in memory, and **Kafka is the source of truth**. On every start the reader:
1. **Reads every partition**, with no consumer group and no committed offsets. The topic is
   keyed by merchant, but terminals span merchants, so one instance needs every event.
2. **Jumps to the first message sent in the last 10 minutes** of each partition
   (`offsets_for_times`). A message's Kafka timestamp is when it was sent, which is never before
   its event time, so this covers every event that can still fall in a window, late ones included.
3. **Reports ready** once it has caught up to where the topic ended at start.

In practice the replay takes well under a second and the service is ready a few seconds after a
restart. The live check with a restart mid-run still gave 0 mismatches. This relies on Kafka
keeping well over 10 minutes of data, and on producers having sane clocks.

### Failures and shutdown (checked by hand with `docker compose`)

| Situation | Behaviour |
|---|---|
| Kafka stops while running | Not ready (503) within ~20 s; liveness stays OK. Ready again shortly after Kafka returns, with no restart |
| Kafka down when the service starts | The reader fails, the service restarts itself until Kafka is up, then rebuilds its state and becomes ready |
| Malformed message | Skipped, counted (`malformed` in `/health/ready`) and logged; the reader keeps going. It leaves no state behind, so a later valid copy of the same transaction is still counted |
| `docker compose stop` | In-flight requests finish (up to 10 s), then the reader stops, Kafka is closed, and the process exits. Exit code 143 means a clean SIGTERM exit; 137 would mean it was killed |

Container details:
- `python:3.11-slim`, non-root, **one** uvicorn worker.
- Exact library versions from `constraints.txt`.
- `init: true`: a small init process (tini) that passes SIGTERM on to uvicorn.
- A 20 s stop grace period.
- `kafka-init` creates the topic with 3 partitions before the service starts.

---

## Limits and next steps

Roughly in priority order:

1. **Training features use hindsight (for Data Science).** Compute them as of arrival time (only
   events that had reached Kafka before the scored transaction), or train on the feature vectors
   the service logs. This removes the only remaining online/offline difference.
2. **Feature definitions, left as specified:**
   - `merchant_amount_sum_5m` adds EUR, GBP and USD without conversion.
   - Raw counts scale with traffic rate (the model was trained at ~5 events/s).
   - Events at the same millisecond exclude each other.
   - An empty window has decline rate 0, the same as "no declines".
3. **Scale-out.** Every instance reads all partitions and holds all the state: fine here, not at
   2,000 events/s. [DESIGN.md](DESIGN.md) describes the shared-store design. Not built.
4. **No load test, auth/TLS, metrics endpoint or CI.** `/health/ready` exposes lag and counters.
   The live checks were run by hand.
5. **Hardening:**
   - Clamp event timestamps to the wall clock plus a small skew, so one bogus future timestamp
     cannot advance the watermark and remove live state.
   - Pick up Kafka partitions added while running.
   - Events more than 10 minutes behind the watermark are dropped (offline would count them).
