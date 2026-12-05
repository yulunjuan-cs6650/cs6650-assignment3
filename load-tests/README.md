# Load tests

`run-test.sh` runs one test from the laptop (Git Bash) against the AWS deployment:

```bash
source notes/aws-env.sh       # KEY, CONSUMER_IP, CLIENT_IP, SERVER_IP, SERVER_PRIVATE_IP (not committed)
BATCH_SIZE=100 FLUSH_INTERVAL_MS=100 PREFETCH=1000 load-tests/run-test.sh b1 64 500000
```

Steps: set the consumer's write-behind settings → restart the consumer → empty the tables (`database/setup.sh reset`) →
start the monitors (`monitoring/monitor.sh`) and `vmstat` on the server and client → run the client on the client EC2
against the server's private IP → stop the monitors → copy everything to `../results/` → plot `<label>-dashboard.png`
and `<label>-summary.txt`.

## Test configurations

All runs: 1 server, 1 consumer, RDS db.t3.small, client warm-up 32 threads, 4 DB writer threads. Results are in
`../results/<label>-*` (output, metrics JSON, monitor CSVs, dashboard, summary); RDS CloudWatch screenshots in
`../results/screenshots/`.

| Label | Purpose | Client threads | Swipes | BATCH_SIZE / FLUSH_INTERVAL_MS / PREFETCH |
|---|---|---|---|---|
| `smoke` | first end-to-end check (laptop client) | 64 | 50,000 | 500 / 500 / 1000 |
| `b1` | batch tuning; **also the baseline** | 64 | 500,000 | **100 / 100 / 1000** (chosen) |
| `b2` | batch tuning | 64 | 500,000 | 500 / 100 / 1000 |
| `b3` | batch tuning | 64 | 500,000 | 500 / 500 / 1000 |
| `b4` | batch tuning | 64 | 500,000 | 1000 / 1000 / 2000 |
| `b5` | batch tuning | 64 | 500,000 | 5000 / 1000 / 10000 |
| `stress-t32`, `-t64`, `-t128`, `-t256` | stress / degradation curve | 32, 64, 128, 256 | 1,000,000 each | 100 / 100 / 1000 |
| `endurance-leak` | first endurance run, stopped after ~10 min (memory leak) | 48 | 7,400,000 planned | 100 / 100 / 1000 |
| `endurance` | endurance after the fix, 25.5 min (cut by the lab session) | 48 | 6.49M reached | 100 / 100 / 1000 |

`index-impact-local.txt`: index cost on writes, local PostgreSQL, 1M rows per configuration.
