-- Clear all data before a load test (keeps tables, indexes and views)
TRUNCATE swipes;
REFRESH MATERIALIZED VIEW skier_day_totals;
REFRESH MATERIALIZED VIEW swipes_per_second;
VACUUM ANALYZE swipes;
