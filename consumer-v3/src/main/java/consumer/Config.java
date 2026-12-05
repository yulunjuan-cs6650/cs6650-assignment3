package consumer;

// All settings are environment variables (or -D system properties) so tuning runs
// only need a restart, not a rebuild.
public final class Config {
  public static final String RABBIT_HOST = get("RABBIT_HOST", "localhost");
  public static final int RABBIT_PORT = Integer.parseInt(get("RABBIT_PORT", "5672"));
  public static final String RABBIT_USER = get("RABBIT_USER", "guest");
  public static final String RABBIT_PASS = get("RABBIT_PASS", "guest");

  // Thread pool bounds for dynamic scaling; at most one thread per resort queue does work
  public static final int MIN_THREADS = Integer.parseInt(get("CONSUMER_MIN_THREADS", "2"));
  public static final int MAX_THREADS = Integer.parseInt(get("CONSUMER_MAX_THREADS", "10"));
  // Max unacked messages per resort channel. A message is acked only after its batch is in
  // the database, so 10 x PREFETCH caps the messages waiting for a write. It must be well
  // above BATCH_SIZE, or batches can never fill and only the flush timer triggers writes.
  public static final int PREFETCH = Integer.parseInt(get("PREFETCH", "1000"));

  public static final int TOP_N = 10;
  // eventIds remembered for in-memory dedup, per generation (keeps 1x..2x this many, see RecentIds)
  public static final int DEDUP_WINDOW = Integer.parseInt(get("DEDUP_WINDOW", "500000"));
  public static final int MAX_PROCESS_ATTEMPTS = 3;
  public static final int HEALTH_PORT = Integer.parseInt(get("HEALTH_PORT", "8081"));
  public static final int MONITOR_INTERVAL_SEC = 5;
  public static final int SCALE_UP_DEPTH = 500;
  public static final int SCALE_DOWN_DEPTH = 50;

  // Database (RDS PostgreSQL)
  public static final String DB_HOST = get("DB_HOST", "localhost");
  public static final int DB_PORT = Integer.parseInt(get("DB_PORT", "5432"));
  public static final String DB_NAME = get("DB_NAME", "skitrak");
  public static final String DB_USER = get("DB_USER", "postgres");
  public static final String DB_PASS = get("DB_PASS", "");

  // Write-behind
  public static final int WRITER_THREADS = Integer.parseInt(get("WRITER_THREADS", "4"));
  public static final int BATCH_SIZE = Integer.parseInt(get("BATCH_SIZE", "500"));
  public static final int FLUSH_INTERVAL_MS = Integer.parseInt(get("FLUSH_INTERVAL_MS", "500"));
  public static final int BUFFER_CAPACITY = Integer.parseInt(get("BUFFER_CAPACITY", "20000"));
  // Retries for errors other than connection failures; then the batch goes to the DLQ
  public static final int MAX_WRITE_ATTEMPTS = Integer.parseInt(get("MAX_WRITE_ATTEMPTS", "5"));
  public static final int BACKOFF_BASE_MS = 100;
  public static final int BACKOFF_MAX_MS = 5_000;

  // Circuit breaker: open after N consecutive connection failures, retry after the cooldown
  public static final int CB_FAILURE_THRESHOLD = Integer.parseInt(get("CB_FAILURE_THRESHOLD", "5"));
  public static final int CB_OPEN_MS = Integer.parseInt(get("CB_OPEN_MS", "10000"));

  private Config() {}

  private static String get(String key, String defaultValue) {
    String value = System.getProperty(key, System.getenv(key));
    return value != null ? value : defaultValue;
  }
}
