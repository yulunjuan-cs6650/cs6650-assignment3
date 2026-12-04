-- Core and analytics queries. The stats and metrics APIs run these as prepared statements
-- ($1, $2 ... become JDBC '?'). Sample values are inlined here so the file runs in psql
-- (e.g. prefix each query with EXPLAIN ANALYZE to check the plan).

-- Q1 Skier's own stats: total runs, total vertical, favorite lift, per resort/day (target < 200 ms)
-- Used by GET /skiers/{skierID}/stats. GROUPING SETS returns the per resort-day rows and the
-- overall row (resort_id and day_id NULL, sorted first) from one index lookup.
SELECT resort_id,
       day_id,
       COUNT(*)                                 AS runs,
       SUM(vertical)                            AS total_vertical,
       mode() WITHIN GROUP (ORDER BY lift_id)   AS favorite_lift,
       MAX(event_ts)                            AS last_ride
FROM swipes
WHERE skier_id = 42                                   -- $1 skierID
GROUP BY GROUPING SETS ((resort_id, day_id), ())
ORDER BY resort_id NULLS FIRST, day_id;

-- Q2 Resort leaderboard for a day: top-N by vertical (target < 100 ms for top 100)
SELECT skier_id, total_vertical, runs
FROM skier_day_totals
WHERE resort_id = 1 AND day_id = 1                    -- $1 resortID, $2 dayID
ORDER BY total_vertical DESC
LIMIT 100;                                            -- $3 N

-- Q3 Resorts a skier visited, with last activity (target < 50 ms)
SELECT resort_id, MAX(event_ts) AS last_activity
FROM swipes
WHERE skier_id = 42                                   -- $1 skierID
GROUP BY resort_id
ORDER BY last_activity DESC;

-- Q4 Active skiers in a time window: unique skier count (target < 500 ms)
-- DISTINCT in a subquery lets the planner use a hash aggregate; COUNT(DISTINCT ...) always
-- sorts. Local test with 1M rows: 60 s window (333k rows) 235 ms vs 242 ms; whole run
-- (1M rows) 605 ms vs 1061 ms. Cost grows linearly with the rows inside the window.
SELECT COUNT(*) AS active_skiers
FROM (SELECT DISTINCT skier_id
      FROM swipes
      WHERE event_ts >= now() - interval '1 minute'   -- $1 startTime
        AND event_ts <  now()) t;                     -- $2 endTime

-- A1 Swipes per second: peak and average over the run
SELECT MAX(swipes) AS peak_per_second,
       ROUND(AVG(swipes), 1) AS avg_per_second
FROM swipes_per_second;

-- A1b Swipes per minute
SELECT date_trunc('minute', second) AS minute, SUM(swipes) AS swipes
FROM swipes_per_second
GROUP BY 1
ORDER BY 1;

-- A2 Most active skiers: top N by vertical across all resorts and days
SELECT skier_id, SUM(total_vertical) AS total_vertical, SUM(runs) AS runs
FROM skier_day_totals
GROUP BY skier_id
ORDER BY total_vertical DESC
LIMIT 10;

-- A3 Most active resorts: top N by swipes
SELECT resort_id, SUM(runs) AS swipes, COUNT(DISTINCT skier_id) AS unique_skiers
FROM skier_day_totals
GROUP BY resort_id
ORDER BY swipes DESC
LIMIT 10;

-- A4 Skier participation patterns: how many skiers visited 1, 2, 3 ... resorts,
-- and the run-count distribution per skier
SELECT resorts_visited, COUNT(*) AS skiers
FROM (SELECT skier_id, COUNT(DISTINCT resort_id) AS resorts_visited
      FROM skier_day_totals GROUP BY skier_id) t
GROUP BY resorts_visited
ORDER BY resorts_visited;

SELECT width_bucket(runs, 0, 50, 10) AS bucket,
       MIN(runs) AS min_runs, MAX(runs) AS max_runs, COUNT(*) AS skiers
FROM (SELECT skier_id, SUM(runs) AS runs FROM skier_day_totals GROUP BY skier_id) t
GROUP BY bucket
ORDER BY bucket;
