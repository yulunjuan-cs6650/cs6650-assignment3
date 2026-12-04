-- SkiTrak Assignment 3 schema (PostgreSQL 14+; RDS PostgreSQL 16/17)
-- Apply with: psql -h <host> -U postgres -d skitrak -f schema.sql
-- Safe to re-run.

-- One row per swipe. Raw events are the source of truth; everything else is derived.
CREATE TABLE IF NOT EXISTS swipes (
  event_id    UUID        PRIMARY KEY,           -- idempotency key: redelivered events are ignored
  skier_id    INTEGER     NOT NULL,
  resort_id   SMALLINT    NOT NULL,
  day_id      SMALLINT    NOT NULL,
  lift_id     SMALLINT    NOT NULL,
  ride_time   SMALLINT    NOT NULL,              -- minute of the ski day, 1..360 (from the client)
  vertical    SMALLINT    NOT NULL,              -- feet, looked up from liftID by the server
  event_ts    TIMESTAMPTZ NOT NULL,              -- when the server accepted the swipe
  written_at  TIMESTAMPTZ NOT NULL DEFAULT now() -- when the consumer persisted it (write-behind lag)
);

-- Q1 skier stats and Q3 resorts visited: look up one skier's ~10-20 rows.
-- Leading skier_id is highly selective (100k skiers); resort_id, day_id follow the GROUP BY.
CREATE INDEX IF NOT EXISTS idx_swipes_skier ON swipes (skier_id, resort_id, day_id);

-- Q4 active skiers in a time window: range scan on time (10 s window: 45 ms vs 163 ms without it).
-- Plain index, not INCLUDE (skier_id): measured with 1M rows, INCLUDE did not change write speed
-- but made the index 4x larger (no B-tree deduplication for INCLUDE indexes), and its index-only
-- scan only helps after VACUUM (60 s window: 236 ms vacuumed, 299 ms not yet vacuumed, 270 ms plain).
CREATE INDEX IF NOT EXISTS idx_swipes_event_ts ON swipes (event_ts);

-- Per skier, per resort-day totals. Serves Q2 (resort leaderboard), most active skiers,
-- most active resorts and participation patterns without scanning the raw table.
-- Refreshed periodically / before analytics (see refresh_analytics()); the real-time
-- leaderboard still comes from the consumer's in-memory aggregate (Assignment 2).
CREATE MATERIALIZED VIEW IF NOT EXISTS skier_day_totals AS
SELECT resort_id,
       day_id,
       skier_id,
       COUNT(*)::INTEGER     AS runs,
       SUM(vertical)::BIGINT AS total_vertical,
       MAX(event_ts)         AS last_activity
FROM swipes
GROUP BY resort_id, day_id, skier_id;

-- Natural key of the view (one row per skier per resort-day)
CREATE UNIQUE INDEX IF NOT EXISTS ux_sdt_key ON skier_day_totals (resort_id, day_id, skier_id);
-- Q2: top-N of one resort-day is a short index scan in vertical order
CREATE INDEX IF NOT EXISTS idx_sdt_leaderboard ON skier_day_totals (resort_id, day_id, total_vertical DESC);

-- Swipes per second (analytics: swipes per second / per minute)
CREATE MATERIALIZED VIEW IF NOT EXISTS swipes_per_second AS
SELECT date_trunc('second', event_ts) AS second,
       COUNT(*)::INTEGER              AS swipes
FROM swipes
GROUP BY 1;

-- Refresh both views, then ANALYZE them: without fresh statistics the planner estimated
-- 17 rows per resort-day and Q2 took 71 ms instead of 0.9 ms (local test, 1M rows).
-- Plain REFRESH (6 s for 1M rows) instead of CONCURRENTLY (18 s): it briefly blocks readers
-- of the views, which is acceptable because analytics run after a load test, not during it.
-- Called by the metrics API before it runs the analytics queries.
CREATE OR REPLACE FUNCTION refresh_analytics() RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  REFRESH MATERIALIZED VIEW skier_day_totals;
  REFRESH MATERIALIZED VIEW swipes_per_second;
  ANALYZE skier_day_totals;
  ANALYZE swipes_per_second;
END;
$$;
