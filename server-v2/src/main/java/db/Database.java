package db;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import mq.RabbitConfig;

import javax.sql.DataSource;

// Read-only connection pool to RDS for the stats and metrics APIs.
// Settings come from environment variables (see deployment/server/setenv.sh).
public final class Database {
  private Database() {}

  public static HikariDataSource create() {
    HikariConfig cfg = new HikariConfig();
    cfg.setJdbcUrl(String.format("jdbc:postgresql://%s:%s/%s",
        RabbitConfig.get("DB_HOST", "localhost"),
        RabbitConfig.get("DB_PORT", "5432"),
        RabbitConfig.get("DB_NAME", "skitrak")));
    cfg.setDriverClassName("org.postgresql.Driver");
    cfg.setUsername(RabbitConfig.get("DB_USER", "postgres"));
    cfg.setPassword(RabbitConfig.get("DB_PASS", ""));
    // Small pool: stats reads take < 1 ms, so a few connections serve many requests.
    // Per server; with 4 servers plus the consumer's 4 writers this stays far below
    // the RDS db.t3.small connection limit.
    cfg.setMaximumPoolSize(Integer.parseInt(RabbitConfig.get("DB_POOL_SIZE", "10")));
    cfg.setMinimumIdle(2);
    cfg.setReadOnly(true);
    cfg.setConnectionTimeout(3_000);
    // Do not fail the webapp if the database is down: ingest must keep working, only the
    // stats and metrics endpoints return 503 until the database is back
    cfg.setInitializationFailTimeout(-1);
    cfg.setPoolName("stats-db-pool");
    return new HikariDataSource(cfg);
  }

  public static void close(DataSource ds) {
    if (ds instanceof HikariDataSource) {
      ((HikariDataSource) ds).close();
    }
  }
}
