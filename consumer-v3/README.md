# Consumer v3 (leaderboard + write-behind persistence)

Build: `mvn clean package` -> `target/consumer.jar`. Run: `java -jar consumer.jar` with the env vars
from `../deployment/consumer/consumer.env` (RabbitMQ, database, write-behind and circuit-breaker settings).

## Flow

```
RabbitMQ resort.1..10 ──► consumer pool (1 channel per resort, in order)
                            1. parse + validate -> PendingWrite
                            2. Aggregator: in-memory totals + top 10 (Assignment 2, stays hot)
                            3. publish leaderboard to leaderboard.fanout if top 10 changed
                            4. put into bounded buffer (no ack yet)
                                  │
                                  ▼
                          writer pool (WRITER_THREADS, one Hikari connection each)
                            batch = BATCH_SIZE rows or FLUSH_INTERVAL_MS after the first row
                            INSERT ... ON CONFLICT (event_id) DO NOTHING, one transaction
                            commit -> ack every message in the batch
                          stats pool: LoadMonitor every 5 s (rates, lag, queue depth, p99)
```

## Thread pools

| Pool | Threads | Job |
|---|---|---|
| Consumer (RabbitMQ deliveries) | 2..10, resized from queue depth | parse, update in-memory leaderboard, enqueue |
| Database writers (`db-writer-N`) | `WRITER_THREADS` (4) | batch inserts, ack after commit |
| Statistics (`stats`) | 1 scheduled | throughput, lag, queue depth, write-latency logging |

## Data integrity

- **Ack after commit**: a message is acked only after its row is in the database, so a crash
  loses nothing (unacked messages are redelivered). `PREFETCH` (unacked per channel) therefore
  limits how many rows can wait for a write and must be well above `BATCH_SIZE`.
- **Idempotent**: the insert ignores a duplicate `event_id`; duplicates are still written-through
  because the first copy may have been counted in memory but never committed.
- **Bounded in-memory dedup** (`RecentIds`): the leaderboard dedup remembers only the most recent
  `DEDUP_WINDOW`..2×`DEDUP_WINDOW` eventIds (default 500k), in two rotating generations. The original unbounded set
  grew ~180 bytes per swipe and would have exhausted the heap after ~6.5M swipes (found by the endurance test).
  Redeliveries only concern unacked messages (≤ 10 × `PREFETCH`), and older duplicates are still ignored by the DB.
- **Connection errors** (database down): the batch is held and retried with exponential backoff
  (100 ms ... 5 s). After `CB_FAILURE_THRESHOLD` consecutive failures the **circuit breaker** opens
  for `CB_OPEN_MS`; then one trial write decides between closed and open again. Meanwhile
  unacked messages hit `PREFETCH`, RabbitMQ stops delivering, and the queues absorb the backlog.
- **Data errors**: retried `MAX_WRITE_ATTEMPTS` times with backoff, then rows are written one by one
  and only the rows that still fail are rejected to the dead-letter queue (`skitrak.dlx` -> `skitrak.dead`).

## Local test (laptop, PostgreSQL 18, DbWriter driven directly)

| Test | Result |
|---|---|
| 200k rows, 200 duplicate eventIds | 200k acked, 199,800 rows (duplicates ignored), ~47k rows/s, batch p99 68 ms |
| 20k rows, 4 rows violating a constraint | 19,996 rows written, exactly 4 dead-lettered |
| 300k rows, database stopped for ~12-15 s mid-run | breaker OPEN -> HALF_OPEN -> OPEN -> HALF_OPEN -> CLOSED; 300k rows, 0 lost, 0 dead-lettered |

## Monitoring

- Log line every 5 s: `processed rate avgLag queueDepth threads duplicates persisted writeRate buffer persistP99 breaker`
- `GET :8081/health`: status plus `db` stats: persisted, batches, retries, deadLettered, buffer depth,
  breaker state, batch latency and persist lag p50/p95/p99, Hikari pool active/idle/waiting.
