#!/bin/bash
# Samples PostgreSQL statistics every few seconds into a CSV (run on an EC2 instance that can
# reach RDS, e.g. the consumer). Counters are cumulative; plot_run.py turns them into rates.
#
#   export PGHOST=<rds-endpoint> PGPASSWORD=...   (PGUSER=postgres, PGDATABASE=skitrak by default)
#   ./db_monitor.sh <out.csv> [interval_sec]
#
# Columns
#   xact_commit/xact_rollback   transactions (cumulative)      -> transactions/s ("queries/sec")
#   tup_inserted, tup_returned  rows written / read            -> rows/s
#   blks_hit, blks_read         buffer-cache hits / misses     -> buffer-pool hit ratio
#   blk_read_time/write_time    ms spent in disk I/O (needs track_io_timing, else 0)
#   wal_bytes                   WAL generated (cumulative)     -> write I/O MB/s
#   db_size_bytes               database size                  -> disk-space growth
#   conn_total/active/idle_in_tx   client connections to this database right now
#   lock_waiting, max_lock_wait_ms sessions waiting on a lock now, longest current lock wait
#   deadlocks                   cumulative
# PostgreSQL keeps no cumulative lock-wait time, so lock waits are sampled.
set -u
OUT=${1:?usage: db_monitor.sh <out.csv> [interval_sec]}
INTERVAL=${2:-5}
export PGUSER="${PGUSER:-postgres}" PGDATABASE="${PGDATABASE:-skitrak}"

SQL="SELECT to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'),
  d.xact_commit, d.xact_rollback, d.tup_inserted, d.tup_returned,
  d.blks_hit, d.blks_read, round(d.blk_read_time)::bigint, round(d.blk_write_time)::bigint,
  (SELECT wal_bytes FROM pg_stat_wal), pg_database_size(current_database()),
  a.total, a.active, a.idle_in_tx, a.lock_waiting, a.max_lock_wait_ms, d.deadlocks
FROM pg_stat_database d,
  (SELECT count(*) AS total,
          count(*) FILTER (WHERE state = 'active') AS active,
          count(*) FILTER (WHERE state LIKE 'idle in transaction%') AS idle_in_tx,
          count(*) FILTER (WHERE wait_event_type = 'Lock') AS lock_waiting,
          COALESCE(max(EXTRACT(EPOCH FROM now() - query_start) * 1000)
                   FILTER (WHERE wait_event_type = 'Lock'), 0)::bigint AS max_lock_wait_ms
   FROM pg_stat_activity
   WHERE datname = current_database() AND backend_type = 'client backend'
     AND pid <> pg_backend_pid()) a
WHERE d.datname = current_database()"

echo "time,xact_commit,xact_rollback,tup_inserted,tup_returned,blks_hit,blks_read,blk_read_time_ms,blk_write_time_ms,wal_bytes,db_size_bytes,conn_total,conn_active,conn_idle_in_tx,lock_waiting,max_lock_wait_ms,deadlocks" > "$OUT"
echo "Writing $OUT every ${INTERVAL}s (Ctrl+C to stop)"
while true; do
  if row=$(psql -X -At -F, -c "$SQL" 2>&1); then
    echo "$row" >> "$OUT"
  else
    echo "$(date -u +%FT%TZ) poll failed: $row" >&2
  fi
  sleep "$INTERVAL"
done
