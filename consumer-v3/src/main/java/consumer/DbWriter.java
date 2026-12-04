package consumer;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientConnectionException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

// Write-behind: consumer threads put swipes into a bounded buffer and return; a separate
// pool of writer threads drains it in batches (BATCH_SIZE rows or FLUSH_INTERVAL_MS after
// the first row, whichever comes first) and inserts each batch in one transaction.
public class DbWriter {
  // Idempotent: a redelivered eventId is ignored, so at-least-once delivery never double counts
  private static final String INSERT_SQL =
      "INSERT INTO swipes (event_id, skier_id, resort_id, day_id, lift_id, ride_time, vertical, event_ts) "
          + "VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (event_id) DO NOTHING";

  private final BlockingQueue<PendingWrite> buffer = new LinkedBlockingQueue<>(Config.BUFFER_CAPACITY);
  private final CircuitBreaker breaker = new CircuitBreaker(Config.CB_FAILURE_THRESHOLD, Config.CB_OPEN_MS);
  private final HikariDataSource dataSource;
  private final ExecutorService writers;

  private final AtomicLong persisted = new AtomicLong();
  private final AtomicLong batches = new AtomicLong();
  private final AtomicLong retries = new AtomicLong();
  private final AtomicLong deadLettered = new AtomicLong();
  // Batch latency: one INSERT batch + commit. Persist lag: server accepted -> row committed.
  private final LatencyHistogram batchLatency = new LatencyHistogram();
  private final LatencyHistogram persistLag = new LatencyHistogram();
  private final LatencyHistogram intervalPersistLag = new LatencyHistogram();

  public DbWriter() {
    HikariConfig cfg = new HikariConfig();
    // reWriteBatchedInserts turns a JDBC batch into multi-row INSERTs: far fewer round trips
    cfg.setJdbcUrl(String.format("jdbc:postgresql://%s:%d/%s?reWriteBatchedInserts=true",
        Config.DB_HOST, Config.DB_PORT, Config.DB_NAME));
    cfg.setDriverClassName("org.postgresql.Driver");
    cfg.setUsername(Config.DB_USER);
    cfg.setPassword(Config.DB_PASS);
    // One connection per writer thread: no writer ever waits for a connection
    cfg.setMaximumPoolSize(Config.WRITER_THREADS);
    cfg.setMinimumIdle(Config.WRITER_THREADS);
    cfg.setAutoCommit(false);          // one transaction (one WAL flush) per batch
    cfg.setConnectionTimeout(5_000);   // fail fast when the database is down
    cfg.setInitializationFailTimeout(-1);  // start even if the database is down; the breaker handles it
    cfg.setPoolName("db-writer-pool");
    dataSource = new HikariDataSource(cfg);

    AtomicInteger n = new AtomicInteger();
    writers = Executors.newFixedThreadPool(Config.WRITER_THREADS,
        r -> new Thread(r, "db-writer-" + n.incrementAndGet()));
  }

  public void start() {
    for (int i = 0; i < Config.WRITER_THREADS; i++) {
      writers.submit(this::runWriter);
    }
  }

  // Called by consumer threads. Blocks only if the buffer is full (backpressure); normally it
  // never is, because PREFETCH already caps the unacked messages below BUFFER_CAPACITY.
  public void submit(PendingWrite w) throws InterruptedException {
    buffer.put(w);
  }

  // Unwritten swipes were never acked, so RabbitMQ redelivers them after a restart
  public void stop() {
    writers.shutdownNow();
    dataSource.close();
  }

  private void runWriter() {
    List<PendingWrite> batch = new ArrayList<>(Config.BATCH_SIZE);
    try {
      while (!Thread.currentThread().isInterrupted()) {
        batch.clear();
        if (fill(batch)) {
          persistWithRetry(batch);
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (RuntimeException e) {
      // Should not happen; log it so a dead writer thread is visible
      System.out.println("Writer thread stopped: " + e);
    }
  }

  // Waits for the first swipe, then collects more until the batch is full or the flush
  // interval (measured from the first swipe) has passed
  private boolean fill(List<PendingWrite> batch) throws InterruptedException {
    PendingWrite first = buffer.poll(Config.FLUSH_INTERVAL_MS, TimeUnit.MILLISECONDS);
    if (first == null) {
      return false;
    }
    batch.add(first);
    long deadline = System.currentTimeMillis() + Config.FLUSH_INTERVAL_MS;
    while (batch.size() < Config.BATCH_SIZE) {
      buffer.drainTo(batch, Config.BATCH_SIZE - batch.size());
      long remaining = deadline - System.currentTimeMillis();
      if (batch.size() >= Config.BATCH_SIZE || remaining <= 0) {
        break;
      }
      PendingWrite next = buffer.poll(remaining, TimeUnit.MILLISECONDS);
      if (next == null) {
        break;
      }
      batch.add(next);
    }
    return true;
  }

  // Connection failures (database down) are retried until the database is back, with the
  // circuit breaker spacing the attempts, so an outage loses nothing. Any other error
  // (bad data) is retried MAX_WRITE_ATTEMPTS times, then rows are written one by one and
  // only the rows that still fail go to the DLQ.
  private void persistWithRetry(List<PendingWrite> batch) throws InterruptedException {
    int attempt = 0;
    int dataFailures = 0;
    while (true) {
      breaker.acquire();
      long start = System.currentTimeMillis();
      try {
        insert(batch);
        breaker.onSuccess();
        long now = System.currentTimeMillis();
        batchLatency.record(now - start);
        for (PendingWrite w : batch) {
          persistLag.record(now - w.eventMillis);
          intervalPersistLag.record(now - w.eventMillis);
          w.onPersisted.run();
        }
        persisted.addAndGet(batch.size());
        batches.incrementAndGet();
        return;
      } catch (SQLException e) {
        attempt++;
        retries.incrementAndGet();
        if (isConnectionError(e)) {
          breaker.onFailure();
          System.out.printf("DB connection error (attempt %d, %d rows held): %s%n",
              attempt, batch.size(), shortMessage(e));
        } else {
          breaker.onSuccess();  // the database answered, so it is up
          dataFailures++;
          System.out.printf("DB write error (attempt %d/%d): %s%n",
              dataFailures, Config.MAX_WRITE_ATTEMPTS, shortMessage(e));
          if (dataFailures >= Config.MAX_WRITE_ATTEMPTS) {
            writeRowByRow(batch);
            return;
          }
        }
        // Exponential backoff: 100, 200, 400 ... ms, capped at 5 s
        long backoff = Math.min((long) Config.BACKOFF_BASE_MS << Math.min(attempt - 1, 16),
            Config.BACKOFF_MAX_MS);
        Thread.sleep(backoff);
      }
    }
  }

  // A batch fails as a whole, so one bad row would dead-letter every good row with it.
  // Retry each row alone: good rows are committed, only the failing ones go to the DLQ.
  private void writeRowByRow(List<PendingWrite> batch) {
    int bad = 0;
    for (PendingWrite w : batch) {
      try {
        insert(Collections.singletonList(w));
        persisted.incrementAndGet();
        w.onPersisted.run();
      } catch (SQLException e) {
        bad++;
        deadLettered.incrementAndGet();
        w.onFailed.run();  // reject -> skitrak.dlx -> skitrak.dead
        System.out.println("Dead-lettered event " + w.eventId + ": " + shortMessage(e));
      }
    }
    System.out.printf("Row-by-row fallback: %d of %d rows dead-lettered%n", bad, batch.size());
  }

  // pgjdbc puts the whole batch's SQL in the BatchUpdateException message; the real cause
  // is the next exception. Keep log lines short.
  static String shortMessage(SQLException e) {
    SQLException cause = e.getNextException() != null ? e.getNextException() : e;
    String msg = String.valueOf(cause.getMessage());
    return msg.length() > 300 ? msg.substring(0, 300) + "..." : msg;
  }

  private void insert(List<PendingWrite> batch) throws SQLException {
    try (Connection c = dataSource.getConnection()) {
      try (PreparedStatement ps = c.prepareStatement(INSERT_SQL)) {
        for (PendingWrite w : batch) {
          ps.setObject(1, w.eventId);
          ps.setInt(2, w.skierId);
          ps.setShort(3, w.resortId);
          ps.setShort(4, w.dayId);
          ps.setShort(5, w.liftId);
          ps.setShort(6, w.rideTime);
          ps.setShort(7, w.vertical);
          ps.setTimestamp(8, w.eventTs);
          ps.addBatch();
        }
        ps.executeBatch();
        c.commit();
      } catch (SQLException e) {
        try {
          c.rollback();
        } catch (SQLException ignored) {
          // connection is probably gone; Hikari discards it
        }
        throw e;
      }
    }
  }

  // SQLState class 08 = connection exception, 57P = server shutting down (e.g. RDS reboot),
  // 53300 = too many connections. Hikari reports "no connection in time" as
  // SQLTransientConnectionException.
  static boolean isConnectionError(SQLException e) {
    if (e instanceof SQLTransientConnectionException || e instanceof SQLRecoverableException) {
      return true;
    }
    String state = e.getSQLState();
    return state != null && (state.startsWith("08") || state.startsWith("57P") || state.equals("53300"));
  }

  // ---- statistics (read by LoadMonitor and HealthServer) ----

  public long getPersisted() {
    return persisted.get();
  }

  public int getBufferDepth() {
    return buffer.size();
  }

  public CircuitBreaker.State getBreakerState() {
    return breaker.getState();
  }

  // p99 of persist lag since the previous call (for drift over a long run), then resets
  public long takeIntervalP99() {
    long p99 = intervalPersistLag.percentile(0.99);
    intervalPersistLag.reset();
    return p99;
  }

  public String statsJson() {
    HikariPoolMXBean pool = dataSource.getHikariPoolMXBean();
    int active = pool == null ? 0 : pool.getActiveConnections();
    int idle = pool == null ? 0 : pool.getIdleConnections();
    int waiting = pool == null ? 0 : pool.getThreadsAwaitingConnection();
    return String.format(
        "{\"persisted\":%d,\"batches\":%d,\"retries\":%d,\"deadLettered\":%d,\"bufferDepth\":%d,"
            + "\"breaker\":\"%s\",\"breakerOpened\":%d,"
            + "\"batchLatencyMs\":{\"p50\":%d,\"p95\":%d,\"p99\":%d},"
            + "\"persistLagMs\":{\"p50\":%d,\"p95\":%d,\"p99\":%d},"
            + "\"pool\":{\"active\":%d,\"idle\":%d,\"waiting\":%d,\"max\":%d},"
            + "\"config\":{\"batchSize\":%d,\"flushIntervalMs\":%d,\"writerThreads\":%d,\"prefetch\":%d}}",
        persisted.get(), batches.get(), retries.get(), deadLettered.get(), buffer.size(),
        breaker.getState(), breaker.getTimesOpened(),
        batchLatency.percentile(0.50), batchLatency.percentile(0.95), batchLatency.percentile(0.99),
        persistLag.percentile(0.50), persistLag.percentile(0.95), persistLag.percentile(0.99),
        active, idle, waiting, Config.WRITER_THREADS,
        Config.BATCH_SIZE, Config.FLUSH_INTERVAL_MS, Config.WRITER_THREADS, Config.PREFETCH);
  }
}
