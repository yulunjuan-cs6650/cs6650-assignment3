# CS6650 Assignment 3 — Persistence, Stats, and Analytics

**Repository:** https://github.com/yulunjuan-cs6650/cs6650-assignment3 (contents: Part D.1)

**Test environment (AWS us-west-2):** all EC2 instances are t3.small (2 vCPU, 2 GiB): 1 RabbitMQ 3.13 (Docker), 1 ingest server
(Tomcat 9, server-v2), 1 consumer (consumer-v3), 1 load client in the same VPC. Database: RDS PostgreSQL, db.t3.small
(2 vCPU, 2 GiB), gp3 20 GiB, Single-AZ.

---

## Part A — Database Design Document

### A.1 Database choice: PostgreSQL on RDS (relational)

- **The queries are relational.** Q1–Q4 and the analytics are aggregations, top-N and time ranges (`SUM`, `GROUP BY`,
  `ORDER BY … LIMIT`, `COUNT(DISTINCT)`), which SQL with B-tree indexes answers directly. A key-value store such as DynamoDB must
  be designed per access pattern, and Q4 (unique skiers in a time window) would need a scan or a separately maintained counter.
- **Idempotency and analytics are built in:** `INSERT … ON CONFLICT (event_id) DO NOTHING` gives idempotent writes, and
  materialized views pre-compute the analytics (MySQL has no materialized views).
- **Strong consistency** on a single primary: once a batch commits, every reader sees it, so the only staleness is the
  write-behind delay (A.3).
- **RDS rather than self-managed on EC2:** automated backups, point-in-time recovery and CloudWatch metrics with no setup.
- **Tradeoff:** a single primary has a write ceiling. That is acceptable here: at 5,100 rows/s, the highest rate the system reached,
  RDS stayed below 23% CPU (Part B).

### A.2 Schema and indexing strategy

```sql
CREATE TABLE swipes (                -- one row per swipe; the source of truth
  event_id UUID PRIMARY KEY,         -- idempotency key
  skier_id INTEGER, resort_id SMALLINT, day_id SMALLINT, lift_id SMALLINT, ride_time SMALLINT, vertical SMALLINT,
  event_ts   TIMESTAMPTZ NOT NULL,              -- when the server accepted the swipe
  written_at TIMESTAMPTZ NOT NULL DEFAULT now() -- when it was persisted: write-behind lag is measurable in SQL
);                                              -- (all columns NOT NULL; see database/schema.sql)
CREATE INDEX idx_swipes_skier    ON swipes (skier_id, resort_id, day_id);    -- Q1, Q3, stats API
CREATE INDEX idx_swipes_event_ts ON swipes (event_ts);                       -- Q4
CREATE MATERIALIZED VIEW skier_day_totals AS                                 -- Q2 and analytics
  SELECT resort_id, day_id, skier_id, COUNT(*) AS runs, SUM(vertical) AS total_vertical, MAX(event_ts) AS last_activity
  FROM swipes GROUP BY resort_id, day_id, skier_id;
CREATE INDEX idx_sdt_leaderboard ON skier_day_totals (resort_id, day_id, total_vertical DESC);
CREATE MATERIALIZED VIEW swipes_per_second AS
  SELECT date_trunc('second', event_ts) AS second, COUNT(*) AS swipes FROM swipes GROUP BY 1;
```

- **Composite `(skier_id, resort_id, day_id)`:** `skier_id` is highly selective (100k skiers, 10–25 rows each), so it leads.
  `resort_id, day_id` follow the stats `GROUP BY`, so one index range returns rows already grouped.
- **Plain `(event_ts)`, not `INCLUDE (skier_id)`:** measured with 1M rows, the covering index gave the same write speed but was 4×
  larger, and its index-only scan only helps after VACUUM. Under continuous writes it was slower (299 vs 270 ms for a 60 s window).
- **Only two secondary indexes, because every index costs writes:** measured in a local test: 118k → 103k → 82k rows/s as each
  one was added (−13% after the first index, −31% cumulative). This is acceptable because writes still have more than 10× headroom over ingest, while Q1/Q3 go from a full scan to
  about 2 ms.
- **Materialized views for analytics:** they add no work on the write path, but they are only as fresh as the last refresh.
  `refresh_analytics()` refreshes them and then runs `ANALYZE`. Without fresh statistics, Q2 took 71 ms instead of 0.7 ms. The
  real-time leaderboard still comes from the consumer's in-memory aggregate (Assignment 2).
- **Prepared statements:** all parameterized queries and the batch insert use JDBC `PreparedStatement` (parameters are bound,
  never concatenated). pgJDBC switches a statement to a server-side prepared statement after 5 executions on the same connection,
  so the batch insert and the stats query reuse their parsed plans; the metrics queries run once per call. The only plain
  `Statement` is the parameterless `SELECT refresh_analytics()`.
- **Result:** every core query is far below its target on RDS: Q1–Q3 ≈ 2 ms, Q4 127–191 ms (B.2).

### A.3 Read-your-own-writes decision for `GET /skiers/{skierID}/stats`

**Decision: read from the database** (the response states `"source":"database"` and `lastRide`, the newest persisted swipe).

| Option | Why not / why |
|---|---|
| Consumer in-memory aggregate | Freshest, but only the aggregating consumer has it, it is lost on restart, and it lacks the favorite lift and per-day detail |
| Hybrid (DB + unflushed buffer) | Fresh and durable, but every server must merge two sources, which gets harder with several consumers |
| **Database (chosen)** | Durable, any server can answer, and SQL computes every field. **Cost:** stale by the write-behind delay |

**The tradeoff is small and tunable.** Measured persist lag (server accept → commit) with the chosen batch settings (100 rows /
100 ms) is p50 ≈ 50 ms and p99 119 ms. It reaches 257 ms only at the stress peak and stays at 104–107 ms throughout the 25-minute
endurance run. A skier who calls `/stats` right after a run almost always sees it. A brand-new skier gets 404 for the first
~0.1 s. The batch tests show p99 lag ≈ the flush interval, so lower staleness means more, smaller transactions: the same knob as
batch sizing. If the database is down, `/stats` returns 503 while ingest continues unaffected.

### A.4 Scaling, backup and recovery

- **No data loss by design:** the server returns 201 only after RabbitMQ confirms the message, and the consumer acks only after the
  DB commit. After a consumer crash, unacked messages are redelivered and the `event_id` upsert absorbs the duplicates. During a DB
  outage, the circuit breaker holds writes and RabbitMQ buffers the backlog (tested: 300k rows, 0 lost).
- **Backup and recovery:** RDS automated snapshots (retention up to 35 days) and point-in-time recovery. To recover, restore to a
  new instance and point `DB_HOST` at it; swipes not yet persisted are still in RabbitMQ.
- **Availability:** Single-AZ for this assignment (half the cost). Production would use Multi-AZ (synchronous standby, automatic
  failover in about 1–2 minutes).
- **Scaling reads:** read replicas for `/stats` and `/metrics`, which are read-only and already tolerate staleness.
- **Scaling writes:** first a larger instance class. After that, partition by day (old partitions can simply be dropped for
  retention) or shard by `resort_id`, which matches the per-resort queues.

---

## Part B — Performance Report

### B.1 How tests were run

`load-tests/run-test.sh <label> <threads> <swipes>` runs one test from the laptop: set the consumer configuration → restart the
consumer → empty the tables → start the monitors → run the client on the client EC2 (private IP) → stop the monitors → collect
the results → plot a 12-panel dashboard. Monitors (`/monitoring`) sample every 5 s: RabbitMQ queue depth, consumer `/health`
(rates, persist lag, buffer, JVM heap, Hikari pool), PostgreSQL statistics (transactions/s, rows/s, connections, lock waits,
buffer hit ratio, blocks read, WAL bytes, DB size), and `vmstat` on the server, client and consumer hosts. RDS CPU, memory and
storage come from CloudWatch (`results/screenshots/`).

### B.2 Query performance on RDS

Measured by the Metrics API after each test (elapsed time includes the JDBC round trip; Q1/Q3 use the top skier, the worst case):

| Query | Target | 500k rows (baseline) | 1M rows (stress) |
|---|---|---|---|
| Q1 skier stats (top skier = worst case) | < 200 ms | 2.1 ms | 1.9 ms |
| Q2 resort-day top 100 | < 100 ms | 2.6 ms | 1.7 ms |
| Q3 resorts visited | < 50 ms | 2.1 ms | 1.4 ms |
| Q4 unique skiers, last 60 s of data | < 500 ms | 127 ms (94,603 skiers) | 191 ms (95,336 skiers) |
| Analytics (swipes/s, top skiers, top resorts, participation) | — | 1.4–284 ms | 1.2–439 ms |
| `refresh_analytics()` | — | 1.8 s | 3.4 s |

Q4 time grows with the number of rows in the window (≈ 0.6–0.7 µs/row in the local 1M-row test; 605 ms when the window
covered all 1M rows), so the metrics API uses a 60-second window ending at the last swipe. For much larger windows, an approximate count (HyperLogLog) or per-minute pre-aggregation would be needed.

### B.3 Batch size optimization (500k swipes each, 64 client threads, 4 writer threads)

| Config | BATCH / FLUSH / PREFETCH | Ingest swipes/s | Avg rows/batch | Batch latency p50/p95/p99 (ms) | Persist lag p50/p95/p99 (ms) | Queue depth avg / peak | DB tx/s |
|---|---|---|---|---|---|---|---|
| **b1** | **100 / 100 ms / 1000** | 4,834 | 96 | 5 / 12 / 39 | **47 / 91 / 119** | 200 / 332 | 43.8 |
| b2 | 500 / 100 ms / 1000 | 4,895 | 131 | 6 / 15 / 100 | 66 / 115 / 199 | 288 / 914 | 28.8 |
| b3 | 500 / 500 ms / 1000 | 4,915 | 477 | 13 / 48 / 164 | 211 / 401 / 499 | 817 / 1,611 | 10.8 |
| b4 | 1000 / 1000 ms / 2000 | 4,970 | 951 | 23 / 116 / 485 | 418 / 792 / 1,037 | 1,541 / 3,313 | 9.2 |
| b5 | 5000 / 1000 ms / 10000 | 4,853 | 1,211 | 29 / 114 / 228 | 549 / 987 / 1,059 | 2,167 / 4,191 | 7.2 |

All five: 0 failed requests, 500,100 rows = 500,100 accepted swipes, 0 retries, 0 dead-lettered, breaker never opened, 0 lock waits.

- **Throughput is the same for every configuration** (≈ 4,850–4,970/s): the DB keeps up with ingest in all cases.
- **Latency follows the flush interval.** Each writer receives ~1,200 rows/s: in b1, b3 and b4 a batch fills in about 83% of
  the flush interval, and in b2 and b5 the timer fires first, so either way a row waits up to about one flush interval
  (p99 persist lag ≈ flush interval). Batch 5000 never filled (1,211 rows on average).
- **Queue depth grows with the flush interval** because messages are acked only after commit, so rows waiting for a batch are
  still counted as unacked in RabbitMQ. PREFETCH must stay well above BATCH_SIZE, or batches can never fill.
- **Larger batches cut DB transactions 6×** (44 → 7 tx/s), but the DB was idle either way.
- **Chosen: b1 (100 rows / 100 ms)** — same throughput, lowest latency (best stats freshness), negligible DB load.
  b1 already fills by size (96 of 100 rows), so at higher write rates it would send more, smaller transactions;
  b2 (500 / 100 ms) would then be the next step.

### B.4 Baseline — 500,000 swipes (b1)

![Baseline dashboard](results/b1-dashboard.png)

| Metric | Value |
|---|---|
| Ingest throughput (main phase) / overall | 4,834 / 4,654 swipes/s; 0 failed |
| Ingest latency (client → 201) | mean 13.0 ms, p95 20 ms, p99 38 ms |
| **Write throughput** | avg 4,349 rows/s, peak 5,260 rows/s (follows ingest) |
| Write latency: batch insert + commit | p50 5 ms, p95 12 ms, p99 39 ms |
| Persist lag (accept → commit) | p50 47 ms, p95 91 ms, p99 119 ms |
| Queue depth (10 queues) | avg 200, peak 332 — stable, no growth |
| Consumer | heap ≤ 361 MB of 1,200 MB; Hikari active ≤ 3 of 4, 0 waiting |
| DB | 44 tx/s, buffer hit ratio 100%, 0 lock waits, 6 connections; 8 MB → 109 MB |
| Queries/sec (writes) | 44 tx/s; one transaction per batch (4,349 rows/s ÷ 96 rows ≈ 45), so this is the write query rate |
| Disk I/O | WAL written avg 1.7 MB/s (peak 2.2); 0 disk blocks read/s (buffer hit ratio 100%); DB size 8 → 109 MB |
| RDS (CloudWatch) | CPU ≤ 13.7% (5-min average); freeable memory 1.11 GB → 949 MB as data entered the cache |

### B.5 Stress — 1,000,000 swipes, increasing client concurrency (degradation curve)

| Client threads | Throughput (swipes/s) | Ingest latency mean / p95 / p99 (ms) | Persist lag p50 / p95 / p99 (ms) | Queue peak | Server CPU | Client CPU | Consumer CPU | DB tx/s |
|---|---|---|---|---|---|---|---|---|
| 32 | 3,224 | 10.0 / 17 / 30 | 60 / 108 / 165 | 791 | 37% | 45% | 16% | 35.9 |
| 64 | 4,672 | 13.6 / 21 / 40 | 49 / 95 / 140 | 325 | 59% | 55% | 18% | 44.8 |
| 128 | 5,120 | 24.5 / 49 / 78 | 56 / 104 / 143 | 467 | 60% | 64% | 21% | 46.5 |
| 256 | 5,126 | 48.2 / 140 / 222 | 63 / 172 / 257 | 312 | 53% | 64% | 19% | 48.2 |

Every run: 0 failures, 1,000,100 rows = 1,000,100 accepted, 0 retries, 0 dead-lettered, 0 lock waits, 0 Hikari waits.
RDS CPU stayed at 10–17.5% (1-minute CloudWatch) across all four runs.

![Stress dashboard, 256 threads](results/stress-t256-dashboard.png)

**Bottleneck analysis.**

- Throughput plateaus at **≈ 5,100 swipes/s**: from 128 to 256 threads throughput is flat while latency doubles — a queue in
  front of a fixed-capacity stage.
- **Not CPU:** no host is saturated (server ≈ 60%, client ≈ 64%, consumer ≈ 20%, RDS < 18%); server CPU even drops at 256 threads.
- **Not the database:** queue depth stays low, the write-behind buffer is nearly empty, Hikari never waits, and persisted rows/s
  track ingest. Persist lag p99 only rises from 140 to 257 ms.
- **The limit is the ingest server's 64-channel RabbitMQ pool with synchronous publisher confirms** (Assignment 2 design: 201 means
  the broker has the message). Little's Law: 64 channels ÷ 5,100/s ≈ 12.5 ms per publish, mostly waiting for the confirm. Beyond
  ~64 concurrent requests, extra requests wait for a channel, so latency grows with concurrency and throughput does not.
  (The RabbitMQ host's own CPU was not monitored; its disk write is part of the confirm time.)
  This matches Assignment 2, where one server plateaued at 5,262/s (main phase) and adding a second server behind the ALB raised
  it to 6,284/s (+19%). Beyond that, more servers or client threads stayed at 6,250–6,450/s with the RabbitMQ broker at 95–99%
  CPU, so beyond one more server the broker would need to scale as well.
- **Degradation is graceful:** no errors or timeouts, only higher ingest latency.
- **Conclusion:** the **maximum sustained write throughput measured is ≈ 5,100 rows/s**, limited by ingest, with the DB below 18% CPU.
  Next steps to raise it: a larger channel pool or batched/asynchronous confirms on the server, or a second server behind the ALB
  (`deployment/alb/create-alb.sh`). The local write test (82k rows/s with all indexes) suggests the DB path has large headroom.

### B.6 Endurance — ~80% of max for 25.5 minutes

**First attempt: memory leak found.** The first endurance run showed the consumer's post-GC heap growing linearly
(8 → 415 MB after 2.2M swipes, ≈ 180 bytes per swipe): the Assignment 2 in-memory dedup set kept every eventId forever, and at that
rate the 1.2 GB heap would have run out after ~6.5M swipes. Shorter tests never showed it because the consumer restarts before each
run. We stopped the run (`results/endurance-leak-*`) and bounded the dedup to the most recent 500k–1M eventIds (`RecentIds`, two
rotating generations). This is safe because redeliveries only concern unacked messages (at most 10 × PREFETCH = 10,000 in flight),
and an older duplicate is still ignored by the DB upsert.

**Rerun with the fix:** 48 client threads (target ≈ 4,100/s), b1 settings, 00:38:54–01:04:28 UTC. The run was cut at 6.49M
swipes (88% of the planned 7.4M) when the AWS Learner Lab session expired and stopped all instances, so the client's final summary
and the accepted-vs-persisted check are missing for this run; the numbers below come from the monitors and the database itself.

![Endurance dashboard](results/endurance-dashboard.png)

| 5-minute block (UTC), from the DB | Swipes | Swipes/s | Persist lag p50 / p99 (ms, `written_at − event_ts`) |
|---|---|---|---|
| 00:38:54–00:40 (partial) | 246,816 | — | 46 / 104 |
| 00:40 | 1,268,647 | 4,229 | 45 / 105 |
| 00:45 | 1,289,479 | 4,298 | 46 / 107 |
| 00:50 | 1,291,860 | 4,306 | 45 / 106 |
| 00:55 | 1,274,640 | 4,249 | 46 / 107 |
| 01:00–01:04:28 (partial) | 1,118,334 | — | 46 / 106 |

| What we watched | Result |
|---|---|
| Throughput drift | none: 4,229–4,306/s in every block; average 4,246/s = 83% of the 5,120/s maximum |
| Latency drift | none: persist lag p99 104–107 ms in every block (5-s consumer p99: avg 129 ms, spikes ≤ 658 ms aligned with WAL checkpoints) |
| Memory leak | fixed: the lowest sampled heap per 5 minutes grew sub-linearly and stayed bounded (220 → 243 → 362 → 304 → 377 MB while swipes grew from 1.5M to 6.4M): 377 MB at the end versus ≈ 1.1 GB that the old set alone would have needed. Both remaining structures have a fixed upper bound (the dedup window of 500k–1M ids and per-skier totals of at most ≈ 1M keys), so growth flattens once every key has been seen |
| Connection pool | Hikari active ≤ 4 of 4, **0 waiting**; DB connections constant at 6 |
| Disk | DB 8 MB → 1,046 MB, linear (≈ 160 bytes per row incl. indexes); RDS free storage 17.85 → 16.24 GB (incl. WAL), plenty left |
| Queue depth | avg 233, short peak 1,352, no accumulation |
| Errors | 0 retries, 0 dead-lettered, breaker never opened, 0 lock waits |
| DB cache | buffer hit ratio started dipping (to 92%) after ~650 s, once the DB grew past ~500 MB and no longer fit in the db.t3.small cache; write latency was unaffected |
| CPU / RDS memory | server avg 50%, client 50%, consumer 18%; RDS CPU 12–22.5% during the run; RDS freeable memory 618–644 MB, flat (no growth) |

<p><img src="results/screenshots/endurance-rds-cpu.png" width="32%"> <img src="results/screenshots/endurance-rds-memory.png" width="32%"> <img src="results/screenshots/endurance-rds-storage.png" width="32%"></p>

### B.7 Resilience (verified locally before deployment, `/consumer-v3/README.md`)

| Test | Result |
|---|---|
| 200k rows with 200 duplicate eventIds | 199,800 rows; duplicates ignored by the upsert |
| 20k rows, 4 rows violating a constraint | 19,996 rows written, exactly 4 dead-lettered (failed batch retried with backoff, then written row by row) |
| DB stopped for ~12–15 s mid-run (300k rows) | breaker CLOSED → OPEN → HALF_OPEN → OPEN → HALF_OPEN → CLOSED; 300k rows, 0 lost, 0 dead-lettered |

**Rate limiting / backpressure:** instead of a separate rate limiter, the pipeline is bounded end to end: the write-behind buffer
(20,000 rows) and PREFETCH cap how much each consumer holds; when the DB is slow or down, RabbitMQ stops delivering and the queues
absorb the backlog; queues are capped at 100k messages, after which the server returns 503 and the client retries with backoff.
**Caching:** no separate cache layer — the stats query takes ~2 ms from the index, and the analytics are already pre-computed in
materialized views.
**Connection pooling:** both sides use HikariCP. The consumer's pool is fixed at 4 = one connection per writer thread, so a writer
never waits for a connection (measured 0 waiting in every run, including the 25-minute endurance test); a larger pool was
unnecessary with the DB below 23% CPU. The server has a separate read-only pool of 10 for `/stats` and `/metrics`, with a 3 s
connection timeout, so a DB outage returns 503 quickly instead of blocking request threads, and ingest is never affected.

### B.8 Tradeoffs

1. **Ack after commit** (vs. ack on buffer): no data loss on a consumer crash, at the cost of more unacked messages and a larger PREFETCH.
2. **Small batches with a short flush interval:** fresher stats and lower queue depth, at the cost of more (small) transactions.
3. **Stats from the DB:** durable and served by any server, at the cost of ~0.1–0.3 s staleness.
4. **Two secondary indexes:** −31% raw write speed for millisecond Q1/Q3/Q4.
5. **Materialized views with plain REFRESH:** fast analytics, but they are only as fresh as the last refresh, and the refresh
   briefly blocks readers of the views (1.8 s at 500k rows, 3.4 s at 1M).
6. **Single-AZ RDS:** half the cost; an AZ failure means restoring from backup.
7. **Bounded in-memory dedup (last 500k–1M eventIds):** constant memory, at the cost that a very old duplicate could be counted
   twice in the in-memory leaderboard; the database is never affected because of the `event_id` upsert.

---

## Part C — Stats API, Metrics API and results log

- `GET /skiers/{skierID}/stats` → 200 with totals, favorite lift, per resort/day breakdown; 404 for an unknown skier; 400 for an
  invalid ID; 503 if the DB is unreachable (ingest is not affected).
- `GET /metrics` → JSON with every core and analytics query result and its `elapsedMs` (core queries also carry `targetMs`,
  `metTarget`). The client waits until the DB row count stops growing, calls `/metrics`, prints a summary table and saves the full
  JSON (`results/<label>-metrics.json`).

**Client log after the baseline run (500k swipes):**

![Metrics API output on the client](results/screenshots/metrics-api-client-log.png)

**Stats API (smoke test):** `GET /skiers/72268/stats` → 200 `{"skierID":72268,"totalRuns":5,"totalVertical":1486,"favoriteLift":40,
"lastRide":"2026-12-04T23:29:22.600469Z","byResortDay":[{"resortID":2,"dayID":1,"runs":1,"vertical":400,"favoriteLift":40}, …],
"source":"database",…}`; `GET /skiers/999999/stats` → 404 `{"message":"no stats for skier 999999"}`.

---

## Part D — Repository and Configuration

### D.1 Repository updates

| Directory | Added or changed in Assignment 3 |
|---|---|
| `/database` | `schema.sql` (table, 2 indexes, 2 materialized views, `refresh_analytics()`), `setup.sh` (create / reset / seed), `queries.sql`, test-data seed |
| `/consumer-v3` | write-behind persistence: batch writer, retry with backoff, DLQ, circuit breaker, bounded dedup (`RecentIds`), `/health` statistics |
| `/server-v2` | `GET /skiers/{skierID}/stats` and `GET /metrics` (`SkierStatsDao`, `MetricsDao`, read-only connection pool) |
| `/client` | `MetricsReporter`: waits until the data is persisted, calls `/metrics`, prints and saves the result |
| `/monitoring` | DB, queue, consumer and host monitors (`monitor.sh` starts them all), `plot_run.py` dashboard |
| `/load-tests` | `run-test.sh` test runner, `README.md` with every test configuration, local index-cost test |
| `/results` | every test's client output, metrics JSON, monitor CSVs, dashboard, summary; RDS screenshots |
| `/deployment` | install scripts (RabbitMQ, Tomcat), deploy scripts, configuration templates (no secrets) |
| `AI_USAGE.md` | AI usage reflection (also appended to this PDF) |

### D.2 Configuration

| Component | Setting | Value |
|---|---|---|
| Consumer — threads | consumer threads (RabbitMQ deliveries) | 2–10, resized from queue depth |
| | DB writer threads = Hikari pool size | 4 |
| | statistics thread | 1 (every 5 s) |
| Consumer — batching | `BATCH_SIZE` / `FLUSH_INTERVAL_MS` | 100 rows / 100 ms (from B.3) |
| | `PREFETCH` (unacked per resort channel) | 1000 |
| | `BUFFER_CAPACITY` | 20,000 rows |
| Consumer — errors | `MAX_WRITE_ATTEMPTS` (data errors) | 5, then row by row; failing rows → DLQ (`skitrak.dlx` → `skitrak.dead`) |
| | backoff | 100 ms, ×2 per attempt, max 5 s |
| | circuit breaker `CB_FAILURE_THRESHOLD` / `CB_OPEN_MS` | 5 consecutive connection failures / 10 s, then one half-open trial |
| Consumer — JDBC | Hikari | max = min idle = 4, connection timeout 5 s, auto-commit off, starts even if the DB is down |
| | driver | `reWriteBatchedInserts=true` (batch → multi-row INSERT), one transaction per batch |
| Server | RabbitMQ channel pool / confirm timeout | 64 / 5 s |
| | DB pool (stats + metrics, read-only) | 10 connections, 3 s connection timeout |
| Database | RDS PostgreSQL | db.t3.small, gp3 20 GiB, Single-AZ, default parameter group |
| Client | warm-up / main phase | 32 threads, then N threads (see each test) |

Files: `deployment/consumer/consumer.env`, `deployment/server/setenv.sh`, `database/schema.sql`, `load-tests/run-test.sh`.
