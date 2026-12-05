# CS6650 Assignment 3 — Persistence, Stats, and Analytics

- `/database` – PostgreSQL schema and setup scripts
- `/consumer-v3` – consumer with write-behind persistence (batch writes, retry/DLQ, circuit breaker)
- `/server-v2` – ingest server + WebSocket leaderboard, plus `GET /skiers/{skierID}/stats` and the metrics API
- `/client` – load client; calls the metrics API after the test and logs the result
- `/monitoring` – queue, system and database metrics scripts
- `/load-tests` – test runner (`run-test.sh`) and the configuration of every test (`README.md`)
- `/results` – results of every test: client output, metrics JSON, monitor CSVs, dashboards, RDS screenshots
- `REPORT.md` – design document and performance report; `AI_USAGE.md` – AI usage reflection
- `/deployment` – deploy scripts for RabbitMQ, server and consumer

Build (each project): `mvn clean package`.
