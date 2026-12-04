# Server v2 (ingest + WebSocket + stats)

Build: `mvn clean package` -> `target/ski-servlet.war` (context path `/ski-servlet`).
Configure with env vars in `<tomcat>/bin/setenv.sh` (see `../deployment/server/setenv.sh`).

Endpoints:
- `POST /skiers/{resortID}/seasons/{seasonID}/days/{dayID}/skiers/{skierID}` — validates, looks up the lift
  vertical, publishes to `skitrak.exchange` with routing key `resort.{resortID}`, waits for the broker
  confirm, then returns 201 (503 if the broker is unavailable).
- `GET /skiers/{skierID}/stats` — the skier's total runs, total vertical, favorite lift, overall and per
  resort/day, read from the database (one `GROUPING SETS` query on `idx_swipes_skier`). 404 if the skier has
  no persisted swipes, 503 if the database is unavailable. Stats can lag the newest swipes because the consumer
  persists write-behind (read-your-own-writes tradeoff, see the design document).
- `GET /health`
- `WebSocket /leaderboard/{resortID}` — pushes real leaderboards received from the `leaderboard.fanout` backplane.

Code:
- `mq/ChannelPool` — one connection, pooled channels, reconnect on drop
- `mq/SwipePublisher` — borrow channel, publish, wait for confirm, return channel
- `mq/Topology` — exchange/queue declarations (identical copy in `consumer`)
- `BackplaneListener` — per-server queue bound to the fanout; forwards to `LeaderboardEndpoint`
- `db/Database` — read-only HikariCP pool to RDS; the webapp starts even if the database is down
- `db/SkierStatsDao` — stats query (prepared statement)
- `AppLifecycle` — opens/closes RabbitMQ and database resources with the webapp
