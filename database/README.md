# Database (PostgreSQL on RDS)

| File | Purpose |
|---|---|
| `schema.sql` | Table, indexes, materialized views, `refresh_analytics()`. Safe to re-run. |
| `queries.sql` | Core queries Q1–Q4 and analytics queries used by the stats and metrics APIs |
| `reset.sql` | Empties the data before a load test |
| `seed_test_data.sql` | Loads N synthetic rows to check plans and latency |
| `setup.sh` | Runs the above from an EC2 instance: `./setup.sh [schema\|reset\|seed [rows]]` |

## Design

- **`swipes`**: one row per swipe, primary key `event_id` (UUID). The consumer writes with
  `INSERT ... ON CONFLICT (event_id) DO NOTHING`, so RabbitMQ redeliveries are not counted twice.
- **`idx_swipes_skier (skier_id, resort_id, day_id)`**: Q1 and Q3. `skier_id` is very selective
  (100k skiers, ~10 rows each at 1M swipes).
- **`idx_swipes_event_ts (event_ts)`**: Q4 time window (10 s window 45 ms vs 163 ms without it).
  Plain rather than `INCLUDE (skier_id)`: see the index measurements below.
- **`skier_day_totals`** (materialized view, per skier per resort-day): Q2 leaderboard, top
  skiers, top resorts, participation patterns. Index `(resort_id, day_id, total_vertical DESC)`
  makes the top-100 a short index scan. The real-time leaderboard still comes from the consumer's memory.
- **`swipes_per_second`** (materialized view): swipes per second / minute.
- Write cost: every insert updates the primary key plus 2 secondary indexes. The views cost
  nothing at write time and are refreshed by `refresh_analytics()` before analytics.

## Index impact on writes (local, 1M rows through DbWriter, 2 runs each)

Raw output: `../load-tests/index-impact-local.txt`.

| Indexes | Rows/s (avg) | vs PK only | Batch p50 | Index size |
|---|---|---|---|---|
| A: PK only | 118,050 | - | 12 ms | 38 MB |
| B: PK + skier | 102,562 | -13% | 15 ms | 61-63 MB |
| C: PK + skier + event_ts INCLUDE (skier_id) | 80,076 | -32% | 19 ms | 101 MB |
| D: PK + skier + event_ts (chosen) | 81,648 | -31% | 19-21 ms | 71 MB |

Each secondary index costs write throughput; INCLUDE did not change write speed (C vs D is within run
to run noise) but made the event_ts index 4x larger (40 MB vs 10 MB: B-tree deduplication does not
apply to INCLUDE indexes). Its index-only scan pays off only after VACUUM: Q4 over a 60 s window took
236 ms vacuumed, 299 ms before VACUUM (333k heap fetches), 270 ms with the plain index, 347 ms with no
index. Even with both indexes the writer sustains ~80k rows/s locally, far above the ~6k/s ingest rate,
so the read speed they buy is worth it.

## Local check (PostgreSQL 18, laptop, 1M synthetic rows)

| Query | Target | Measured |
|---|---|---|
| Q1 skier stats | < 200 ms | 0.6 ms |
| Q2 resort-day top 100 | < 100 ms | 0.7 ms (71 ms before `ANALYZE` of the view) |
| Q3 resorts visited | < 50 ms | 0.4 ms |
| Q4 active skiers, 60 s window (333k rows) | < 500 ms | 233 ms (270 ms with the final plain index) |
| Q4 active skiers, whole run (1M rows) | < 500 ms | 605 ms (1061 ms with `COUNT(DISTINCT)`) |
| `refresh_analytics()` | — | 6.5 s (18 s with `REFRESH ... CONCURRENTLY`) |

Q4 grows linearly with the rows in the window, so the metrics API uses a 60 s window.
RDS `db.t3.small` numbers will be measured after deployment.
