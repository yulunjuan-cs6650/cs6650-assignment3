package client;

public class Config {
  public static final int TOTAL_SWIPES = 500_000;

  public static final int WARMUP_THREADS = 32;
  public static final int WARMUP_SWIPES_PER_THREAD = 1000;
  public static final int DEFAULT_MAIN_THREADS = 200;

  public static final int NUM_RESORTS = 10;
  public static final int SEASON_ID = 2026;
  public static final int DAY_ID = 1;

  public static final int MAX_RETRIES = 5;
  public static final long BASE_BACKOFF_MS = 50;
  public static final int REQUEST_TIMEOUT_SEC = 10;

  public static final int LITTLES_LAW_SAMPLES = 100;

  public static final long DRAIN_WAIT_MS = 10_000;

  // Metrics API after the run: poll the row count until it is unchanged for
  // PERSIST_STABLE_POLLS polls in a row, then call /metrics (refresh + all queries take ~10 s)
  public static final long PERSIST_POLL_MS = 2_000;
  public static final int PERSIST_STABLE_POLLS = 2;
  public static final long PERSIST_WAIT_MAX_MS = 300_000;
  public static final int METRICS_TIMEOUT_SEC = 120;
}