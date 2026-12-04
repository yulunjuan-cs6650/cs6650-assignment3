# Monitoring

## One command per test run (on the consumer EC2 instance)

```bash
./monitor.sh start baseline-500k     # before starting the client
# ... run the client ...
./monitor.sh stop                    # after the client printed the metrics summary
```

`monitor.sh` reads the RabbitMQ and database settings from `~/consumer.env` and writes to `~/results/`:

| File | Written by | Contents (every 5 s) |
|---|---|---|
| `<label>-db.csv` | `db_monitor.sh` | PostgreSQL counters: transactions, rows inserted/read, buffer hits/reads, disk I/O time, WAL bytes, database size, connections (total/active/idle in transaction), sessions waiting on locks, longest current lock wait, deadlocks |
| `<label>-consumer.csv` | `consumer_monitor.py` | consumer `/health`: processed/persisted counts, queue and buffer depth, persist-lag p99 of the last interval, cumulative batch/persist percentiles, retries, dead-lettered, breaker, Hikari pool, JVM heap |
| `<label>-queue.csv` | `queue_monitor.py` | per resort queue: depth, ready, unacked, publish/deliver/ack rates (RabbitMQ management API, port 15672 must be reachable from the consumer instance) |
| `<label>-consumer-host-vmstat.log`, `-net.csv` | `system_monitor.sh` | consumer host CPU, memory, network |

## After the run (on the laptop)

```bash
scp -i key.pem 'ec2-user@<consumer>:results/baseline-500k-*' results/
python monitoring/plot_run.py results baseline-500k
```

`plot_run.py` writes `<label>-dashboard.png` (12 panels on one time axis: ingest vs persisted rate,
queue depth, buffer depth, persist-lag p99, heap, pool, DB transactions/s, rows inserted/s, buffer-pool
hit ratio, connections, WAL MB/s, database size) and `<label>-summary.txt` (the numbers for the report).
Needs `matplotlib`.

## Not covered by the scripts

- **RDS** CPU, freeable memory, read/write IOPS, disk queue depth: CloudWatch (RDS console ->
  `skitrak-db` -> Monitoring); take screenshots for the test window.
- Server and RabbitMQ hosts: run `system_monitor.sh` there if needed; RabbitMQ console graphs.
- PostgreSQL keeps no cumulative lock-wait time, so lock waits are sampled (`lock_waiting`,
  `max_lock_wait_ms`). The write path uses `INSERT ... ON CONFLICT DO NOTHING` on unique UUIDs, so no
  row is contended and lock waits are expected to stay at 0.

## Older (Assignment 2) tools still here

- `summarize_queue.py <label>-queue.csv` — peak/avg queue depth and producer/consumer rates.
- Consumer log: `journalctl -u skitrak-consumer -f` prints rates, lag, queue depth, persisted rows,
  write rate, buffer depth, persist p99 and breaker state every 5 s.
