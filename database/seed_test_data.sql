-- Fills swipes with N synthetic rows shaped like the load client's traffic
-- (100k skiers, 10 resorts, 40 lifts, day 1, timestamps spread over ~3 minutes).
-- Used only to check query plans and latency before the real load test.
-- Run: psql ... -v n=1000000 -f seed_test_data.sql
\if :{?n}
\else
  \set n 1000000
\endif

INSERT INTO swipes (event_id, skier_id, resort_id, day_id, lift_id, ride_time, vertical, event_ts)
SELECT md5(i::text || random()::text)::uuid,
       1 + floor(random() * 100000)::int,
       1 + floor(random() * 10)::int,
       1,
       lift,
       1 + floor(random() * 360)::int,
       60 + (lift - 1) * 340 / 39,                          -- same 60..400 ft spread as LiftVerticals
       now() - interval '3 minutes' + (i * interval '180 seconds' / :n)
FROM generate_series(1, :n) AS i,
     LATERAL (SELECT 1 + floor(random() * 40)::int + 0 * i AS lift) l  -- refers to i so it runs per row
ON CONFLICT (event_id) DO NOTHING;

SELECT refresh_analytics();
VACUUM ANALYZE swipes;
SELECT COUNT(*) AS rows FROM swipes;
