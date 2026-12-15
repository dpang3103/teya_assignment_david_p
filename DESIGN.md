# DESIGN: scaling and operating fraud scoring

## 3a. Scale and deploy

**Constraints.** Exact parity needs event-level state: pre-bucketed counters can't match
`[t − w, t)` at the window edges, because a bucket can't tell which of its events fall before
`t − w`. And the topic is keyed by merchant while terminals span
merchants, so today every instance reads all partitions, holds all the state and replays
10 minutes on start: fine at 5 events/s, not at 2,000/s.

### Recommendation: shared feature state, stateless scoring

```
 gateway ──POST /score──▶ [ scoring API  × N ] ──2 range reads──▶ ┐
                                                                  │  feature state
 transactions (Kafka) ──▶ [ ingest writer × P ] ──2 writes/event─▶ ┘  (Redis, sharded)
                                  │
                                  └──▶ served-feature log ──▶ offline skew / training data
```

**Ingest writer**: a plain Kafka consumer group, with no more replicas than partitions (24–48).

- Per event, one entry in the merchant's Redis sorted set and one in the terminal's, scored by
  event time, holding `transaction_id|amount|declined`. Late events land in place; partitioning
  no longer matters because the state is shared.
- Trims entries older than *newest event time − 10 min* (window + allowed lateness).
- Commits offsets after the write (at least once); a repeated `transaction_id` leaves one entry,
  so replays are safe. Rebuilding the store = resetting offsets to *now − 10 min*.

**Feature state**: Redis Cluster, sharded by key, replicated across zones.

**Scoring API**: stateless, horizontally scaled.

- One pipelined round trip per request: `[t − 5 min, t)` on the merchant, `[t − 1 min, t)` on the
  terminal, aggregated by **the same feature code as today**, so the parity tests stay valid.
- Ready when Redis is reachable and the writer's heartbeat (newest event time, lag) is fresh;
  otherwise 503, the same fail-closed contract as today. No replay, no single-worker limit.

### Sizing at 2,000 events/s (peak)

- **Redis**: ~4k writes/s and ~4k range reads/s; state ~1.2M events × 2 sets ≈ 0.3 GB.
- **Scoring API**: ~4–8 pods for p99 < 50 ms end to end, once the per-request DataFrame is
  replaced by a NumPy row. To be confirmed by a load test.

**Weak spot: hot keys.** A merchant at 100 events/s holds ~30k entries per window. The exact fix:
per-second partial sums inside the window, exact entries only at the two edge seconds.

### Deploy

Scoring is on the card-authorisation path, so latency decides: API, Redis and Kafka run in the
**same region and zones as the payments gateway**, on private networking with mTLS.

- **Kubernetes** (probes, autoscaling and progressive rollouts are native): one Deployment for the
  API, autoscaled and spread over three zones, and one for the writer (replicas ≤ partitions).
- **Managed Kafka and Redis**; **models pulled by version from the registry** at start-up, so a
  model change needs no code release.

*On Azure, the platform I know best*, this is AKS, Azure Managed Redis, Container Registry and
Key Vault (AWS: EKS, ElastiCache, ECR, Secrets Manager). Nothing in the design depends on the cloud.

**Alternatives.** *Partitioned in-process state*: routing leaks into the gateway and the two keys
live on different instances. *Flink into a feature store*: right for many models, too heavy for
four features; the writer can become that job later without changing the API.

## 3b. Operate it

### Keeping online and offline consistent

1. **One feature-definition package** for training and serving: two definitions caused this skew.
2. **Parity tests in CI** for every feature or model change.
3. **Log every served feature vector**; a nightly Spark job recomputes them offline and reports
   skew per feature. Skew beyond the late-event gap is a bug.
4. **Point-in-time training** (features as of arrival, or the logged vectors) closes the
   late-event gap, which affects ~60% of rows today. The most valuable fix; owned by Data Science.
5. **Versioned features**: the API refuses a model whose feature-set version it does not serve.

### Monitoring and alerting

Prometheus and Grafana for metrics, OpenTelemetry for traces, alerts to the on-call tool.

- **Service**: request rate, p99 latency, 5xx, 503 not-ready. *Page* on SLO burn.
- **Pipeline**: writer lag, event→store delay, late-event rate, malformed events, Redis
  latency. *Page* on lag > ~10 s or a stale heartbeat; *ticket* on malformed > 0.
- **Features**: drift vs training (PSI), share of zeros, online/offline skew, **traffic volume**
  (raw counts scale with the rate). *Ticket* on PSI > 0.2, skew or a volume shift.
- **Model**: score distribution and share above the threshold; AUC/precision once chargebacks
  arrive (weeks later). *Ticket* on a score or alert-rate shift.

### Rolling out a new model safely

1. **Register** it in MLflow with its feature-set version, offline metrics and parity results.
2. **Shadow**: both models score every request, only the live score is returned; compare both.
3. **Canary**: 1–5% of traffic, then step up (Argo Rollouts), with automatic rollback on latency,
   errors or a score-distribution guardrail.
4. **Promote**, keeping the previous version deployed. `model_version` is in every response.

### What I skipped, and what I'd do next

The shared store and writer are not built. Next: point-in-time training features, a load test at
2,000 events/s, auth/TLS ([full list](README.md#limits-and-next-steps)).
