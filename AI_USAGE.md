# AI Usage Reflection — Assignment 3

**Tool:** Claude Code (Claude Opus), used in VS Code with access to the repository and, during deployment, ssh to my EC2 instances.

## 1. Where and for what I used AI

| Area | What the AI did | What I did |
|---|---|---|
| Schema and queries (`/database`, `MetricsDao`, `SkierStatsDao`) | Drafted the SQL, the materialized views and `EXPLAIN ANALYZE` runs on a local 1M-row dataset | Chose the indexes and the read path for the stats API; checked the plans and the numbers |
| Write-behind consumer (`/consumer-v3`) | Wrote the batching writer, retry/backoff, circuit breaker, DLQ handling and the `/health` statistics | Designed the ack strategy and the idempotency rules (sections 3 and 4 below) |
| Stats and metrics APIs, client `MetricsReporter` | Wrote the servlets and the client-side polling and summary table | Reviewed edge cases (404/400/503, empty DB) |
| Monitoring (`/monitoring`) | Wrote the DB, queue and consumer monitors and the 12-panel dashboard plot | Decided which metrics map to the assignment's requirements |
| Deployment and tests (`/deployment`, `load-tests/run-test.sh`) | Wrote the deploy and install scripts and the one-command test runner; ran the tests over ssh | Launched the instances, set the security groups and passwords, reviewed every result before the next step |
| Report | Drafted `REPORT.md` from my notes and the measured results | Checked every number against the result files and edited the text |

## 2. Suggestions I accepted

1. **Row-by-row fallback before the DLQ.** In the first version, one bad row made its whole batch of 500 fail, and after the retries
   the whole batch went to the dead-letter queue: in a local test, 4 bad rows sent 2,000 rows (1,996 of them valid) to the DLQ.
   The AI suggested retrying the batch, then writing it row by row so that only the failing rows are dead-lettered. I accepted it
   because the slow path only runs on rare data errors, and connection errors are classified separately (SQLState 08/57P/53300), so a
   DB outage never sends data to the DLQ. Result: 19,996 rows written, exactly 4 dead-lettered.
2. **Batch size 100 / flush 100 ms, and the bottleneck analysis.** After the five batch tests showed identical throughput
   (≈ 4,900/s), the AI recommended the smallest batch because latency was set by the flush interval, not by the batch size
   (p99 persist lag 119 ms vs 499–1,059 ms for the larger configurations) and the DB was idle either way. It also explained the
   5,100/s plateau in the stress test as the server's 64-channel pool with synchronous publisher confirms (Little's Law:
   64 ÷ 5,100/s ≈ 12.5 ms per publish). I accepted both after checking the evidence: throughput flat from 128 to 256 threads while
   latency doubled, no host CPU saturated, RDS below 18% CPU.

## 3. Suggestions I rejected or had to correct

1. **`INCLUDE (skier_id)` on the time index.** The first schema draft used a covering index so that Q4 could use an index-only
   scan. It sounded right, but I wanted it measured before keeping it. With 1M rows it gave the same write speed as a plain index,
   was 4× larger (B-tree deduplication does not apply to INCLUDE indexes), and its index-only scan only helps after VACUUM: under
   continuous writes it was slower (299 ms vs 270 ms for a 60 s window). I replaced it with a plain index.
2. **The deployment plan assumed my AMI already had Java and Tomcat.** It did not, and the server deploy failed
   (`/opt/tomcat9` missing). Instead of rebuilding the AMI, we added `deployment/server/install-tomcat.sh`, so the server setup is
   reproducible from the repository rather than hidden in an image.
3. **The CPU monitoring reported 100% peaks on every host.** The AI's awk script parsed the header lines that `vmstat` repeats
   every few screens, counted the text `id` as 0% idle and reported 100% CPU. That would have pointed the bottleneck analysis at
   CPU, which was wrong. The "every host exactly 100%" pattern looked suspicious; the fix (only numeric lines) let us recompute the
   existing logs without rerunning: server ≈ 60%, client ≈ 64%.

## 4. Decisions I reasoned through myself

- **Stats API reads from the database** rather than the consumer's in-memory aggregate: memory is only on one consumer, is lost on
  restart, and lacks the favorite lift and per-day breakdown. I accepted the staleness and measured it (p99 119 ms with the chosen
  settings), and I can shorten it by lowering the flush interval — the same tradeoff as batch sizing.
- **Ack only after the DB commit, and PREFETCH must be well above BATCH_SIZE.** Acking on buffer insert would lose buffered rows on
  a crash. But with ack-after-commit, the Assignment 2 prefetch (100 × 10 channels = 1,000 unacked messages) would cap the rows
  waiting for a write, so batches of 1,000 or 5,000 could never fill. By Little's Law the pipeline needs about throughput × persist
  latency ≈ 6,000/s × 0.6 s ≈ 3,600 messages in flight, so I raised PREFETCH to 1,000 per channel (10,000 total). The batch tests
  confirmed the coupling: batch 5,000 needed PREFETCH 10,000.
- **Duplicates are still written to the database.** The in-memory dedup only knows an eventId was *seen*, not that it was
  *committed*: if the RabbitMQ channel drops after the swipe was aggregated but before its batch commits, the message is redelivered
  and skipping the DB write could lose it. The `ON CONFLICT (event_id) DO NOTHING` upsert makes the extra write harmless.

## 5. Something neither of us anticipated: a memory leak found by the endurance test

During the first 30-minute endurance run, the consumer's post-GC heap grew linearly (8 → 415 MB after 2.2M swipes, ≈ 180 bytes per
swipe). The cause was the Assignment 2 dedup set, which kept **every** eventId forever; at that rate the 1.2 GB heap would have run
out after about 6.5M swipes. Shorter tests never showed it, because the consumer restarted before each run. I chose to stop the run
and fix it rather than only document it. The fix (`RecentIds`) keeps only the most recent 500k–1M eventIds in two rotating
generations: redeliveries only concern unacked messages (at most 10 × PREFETCH = 10,000 in flight), and older duplicates are still
stopped by the database upsert from the decision above. A local test with 7.4M ids stayed at 66–108 MB. In the endurance rerun the consumer's
heap minimum was 304 MB after 5.76M swipes, where the old set alone would have needed about 1 GB, and throughput and persist lag
did not drift over 25 minutes (REPORT.md, B.6).
