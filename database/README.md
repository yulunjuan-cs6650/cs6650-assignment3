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
- **`idx_swipes_event_ts (event_ts) INCLUDE (skier_id)`**: Q4 time window and swipes per second.
- **`skier_day_totals`** (materialized view, per skier per resort-day): Q2 leaderboard, top
  skiers, top resorts, participation patterns. Index `(resort_id, day_id, total_vertical DESC)`
  makes the top-100 a short index scan. The real-time leaderboard still comes from the consumer's memory.
- **`swipes_per_second`** (materialized view): swipes per second / minute.
- Write cost: every insert updates the primary key plus 2 secondary indexes. The views cost
  nothing at write time and are refreshed by `refresh_analytics()` before analytics.

## Local check (PostgreSQL 18, laptop, 1M synthetic rows)

| Query | Target | Measured |
|---|---|---|
| Q1 skier stats | < 200 ms | 0.6 ms |
| Q2 resort-day top 100 | < 100 ms | 0.7 ms (71 ms before `ANALYZE` of the view) |
| Q3 resorts visited | < 50 ms | 0.4 ms |
| Q4 active skiers, 60 s window (333k rows) | < 500 ms | 233 ms |
| Q4 active skiers, whole run (1M rows) | < 500 ms | 605 ms (1061 ms with `COUNT(DISTINCT)`) |
| `refresh_analytics()` | — | 6.5 s (18 s with `REFRESH ... CONCURRENTLY`) |

Q4 grows linearly with the rows in the window, so the metrics API uses a 60 s window.
RDS `db.t3.small` numbers will be measured after deployment.
