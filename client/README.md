# Client (Assignment 1/2 load client + Assignment 3 metrics call)

Usage: `java -jar client.jar <baseUrl> [mainThreads] [totalSwipes] [runLabel]`

- `baseUrl` — e.g. `http://<alb-dns>/ski-servlet` (or a single server's `http://<ip>:8080/ski-servlet`)
- `mainThreads` — main-phase sender threads (default 200)
- `totalSwipes` — default 500000; 1000000 for the stress test
- `runLabel` — prefix for the files in `../results/`

After sending, it waits 10 s so subscribers receive the final standings, then prints the ingest
metrics, per-resort update counts and the last leaderboard each subscriber received.

Assignment 3 (`MetricsReporter`): the client then polls `GET /metrics?countOnly=true` every 2 s until the
database row count stops growing (the write-behind consumer has persisted everything), calls `GET /metrics`,
prints a summary table (core query timings vs targets, analytics results) and saves the full response.
Run `database/setup.sh reset` before each test so the row count matches the swipes sent in that run.

Output files in `../results/`:
- `<runLabel>-latency.csv` — one line per request (git-ignored, large)
- `<runLabel>-throughput.csv` — swipes/s per 10 s bucket
- `<runLabel>-metrics.json` — full `/metrics` response, pretty-printed
