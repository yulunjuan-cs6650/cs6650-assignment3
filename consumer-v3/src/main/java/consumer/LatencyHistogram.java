package consumer;

import java.util.Arrays;

// Fixed 1 ms buckets up to 60 s: constant memory however long the run, exact to the ms.
public class LatencyHistogram {
  private static final int MAX_MS = 60_000;
  private final long[] counts = new long[MAX_MS + 1];
  private long total;

  public synchronized void record(long ms) {
    counts[(int) Math.max(0, Math.min(ms, MAX_MS))]++;
    total++;
  }

  public synchronized long percentile(double p) {
    if (total == 0) {
      return 0;
    }
    long rank = (long) Math.ceil(p * total);
    long seen = 0;
    for (int i = 0; i <= MAX_MS; i++) {
      seen += counts[i];
      if (seen >= rank) {
        return i;
      }
    }
    return MAX_MS;
  }

  public synchronized long count() {
    return total;
  }

  public synchronized void reset() {
    Arrays.fill(counts, 0);
    total = 0;
  }
}
