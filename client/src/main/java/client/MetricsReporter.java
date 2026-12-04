package client;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

// After the load test: waits until the write-behind consumer has persisted every swipe, then
// calls GET /metrics, prints a summary (for the report screenshot) and saves the full JSON.
public class MetricsReporter {
  private static final Gson PRETTY = new GsonBuilder().setPrettyPrinting().serializeNulls().create();

  private final HttpClient client;
  private final String baseUrl;

  public MetricsReporter(HttpClient client, String baseUrl) {
    this.client = client;
    this.baseUrl = baseUrl;
  }

  public void run(long sentSuccessfully, long lastRequestEndMs, Path jsonFile) {
    System.out.println("\n===== Metrics API (GET " + baseUrl + "/metrics) =====");
    try {
      long rows = waitForPersistence();
      double drainSec = (System.currentTimeMillis() - lastRequestEndMs) / 1000.0;
      System.out.printf("Persistence: %,d rows in the database, %,d swipes accepted in this run (incl. RTT probes); "
          + "row count stable %.1f s after the last request%n", rows, sentSuccessfully, drainSec);
      if (rows != sentSuccessfully) {
        System.out.println("  (counts differ: the database holds earlier runs unless reset.sql ran first)");
      }

      long start = System.currentTimeMillis();
      String body = get("/metrics", Config.METRICS_TIMEOUT_SEC);
      long elapsed = System.currentTimeMillis() - start;
      JsonObject m = JsonParser.parseString(body).getAsJsonObject();

      Files.createDirectories(jsonFile.getParent());
      Files.writeString(jsonFile, PRETTY.toJson(m));
      printSummary(m, elapsed);
      System.out.println("Full metrics JSON written to " + jsonFile.toAbsolutePath().normalize());
    } catch (Exception e) {
      System.out.println("Metrics API call failed: " + e);
    }
  }

  // Polls the row count until it stops growing: the consumer flushes at least every
  // FLUSH_INTERVAL_MS (<= 1 s), so an unchanged count over several seconds means it is drained
  private long waitForPersistence() throws Exception {
    long deadline = System.currentTimeMillis() + Config.PERSIST_WAIT_MAX_MS;
    long previous = -1;
    int stablePolls = 0;
    while (System.currentTimeMillis() < deadline) {
      JsonObject ds = firstRow(JsonParser.parseString(get("/metrics?countOnly=true", 30))
          .getAsJsonObject().getAsJsonObject("dataset"));
      long rows = ds.get("total_swipes").getAsLong();
      stablePolls = rows == previous ? stablePolls + 1 : 0;
      if (stablePolls >= Config.PERSIST_STABLE_POLLS) {
        return rows;
      }
      previous = rows;
      Thread.sleep(Config.PERSIST_POLL_MS);
    }
    System.out.println("  (gave up waiting for the row count to settle)");
    return previous;
  }

  private String get(String path, int timeoutSec) throws Exception {
    HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + path))
        .timeout(Duration.ofSeconds(timeoutSec)).GET().build();
    HttpResponse<String> res = client.send(req, HttpResponse.BodyHandlers.ofString());
    if (res.statusCode() != 200) {
      throw new IllegalStateException("HTTP " + res.statusCode() + ": " + res.body());
    }
    return res.body();
  }

  private static void printSummary(JsonObject m, long callMs) {
    if (m.has("message")) {
      System.out.println(m.get("message").getAsString());
      return;
    }
    JsonObject ds = firstRow(m.getAsJsonObject("dataset"));
    System.out.printf("Call took %d ms (server %s); refresh_analytics %s ms%n", callMs,
        str(m, "server"), m.has("refreshAnalyticsMs") ? m.get("refreshAnalyticsMs").getAsString() : "skipped");
    System.out.printf("Dataset: %,d swipes, first %s, last %s%n",
        ds.get("total_swipes").getAsLong(), str(ds, "first_swipe"), str(ds, "last_swipe"));

    JsonObject core = m.getAsJsonObject("coreQueries");
    System.out.println("\nCore query                                    elapsed  target  met  result");
    JsonObject q1 = core.getAsJsonObject("q1SkierStats");
    JsonObject q1Total = firstRow(q1);
    coreLine("Q1 skier stats (skier " + param(q1, "skierID") + ")", q1, String.format(
        "%s runs, %s ft, favorite lift %s, %d resort-days", str(q1Total, "runs"), str(q1Total, "total_vertical"),
        str(q1Total, "favorite_lift"), rows(q1).size() - 1));
    JsonObject q2 = core.getAsJsonObject("q2ResortLeaderboard");
    JsonObject q2Top = firstRow(q2);
    coreLine("Q2 leaderboard resort " + param(q2, "resortID") + " day " + param(q2, "dayID") + " top 100", q2,
        q2Top == null ? "no rows" : String.format("%s rows, #1 skier %s with %s ft",
            q2.get("rowCount").getAsString(), str(q2Top, "skier_id"), str(q2Top, "total_vertical")));
    JsonObject q3 = core.getAsJsonObject("q3SkierResorts");
    coreLine("Q3 resorts visited (skier " + param(q3, "skierID") + ")", q3, rows(q3).size() + " resorts");
    JsonObject q4 = core.getAsJsonObject("q4ActiveSkiers");
    coreLine("Q4 active skiers, last " + param(q4, "windowSec") + " s", q4,
        String.format("%,d unique skiers", firstRow(q4).get("active_skiers").getAsLong()));

    JsonObject a = m.getAsJsonObject("analytics");
    System.out.println("\nAnalytics");
    JsonObject sps = firstRow(a.getAsJsonObject("swipesPerSecond"));
    analyticsLine("Swipes per second", a.getAsJsonObject("swipesPerSecond"), String.format(
        "peak %s, average %s over %s s", str(sps, "peak_per_second"), str(sps, "avg_per_second"),
        str(sps, "active_seconds")));
    analyticsLine("Swipes per minute", a.getAsJsonObject("swipesPerMinute"),
        join(a.getAsJsonObject("swipesPerMinute"), "minute", "swipes", 10));
    analyticsLine("Most active skiers (vertical)", a.getAsJsonObject("mostActiveSkiers"),
        join(a.getAsJsonObject("mostActiveSkiers"), "skier_id", "total_vertical", 5));
    analyticsLine("Most active resorts (swipes)", a.getAsJsonObject("mostActiveResorts"),
        join(a.getAsJsonObject("mostActiveResorts"), "resort_id", "swipes", 5));
    analyticsLine("Participation: resorts visited", a.getAsJsonObject("participationResortsVisited"),
        join(a.getAsJsonObject("participationResortsVisited"), "resorts_visited", "skiers", 10));
    analyticsLine("Participation: runs per skier", a.getAsJsonObject("participationRunsPerSkier"),
        joinRange(a.getAsJsonObject("participationRunsPerSkier")));
  }

  private static void coreLine(String name, JsonObject q, String result) {
    System.out.printf("%-40s %8.2f ms %4s ms  %-4s %s%n", name, q.get("elapsedMs").getAsDouble(),
        q.get("targetMs").getAsString(), q.get("metTarget").getAsBoolean() ? "yes" : "NO", result);
  }

  private static void analyticsLine(String name, JsonObject q, String result) {
    System.out.printf("%-40s %8.2f ms  %s%n", name, q.get("elapsedMs").getAsDouble(), result);
  }

  // "key: value" pairs of the first n rows, e.g. "10489: 6472, 5813: 6390"
  private static String join(JsonObject q, String key, String value, int n) {
    StringBuilder sb = new StringBuilder();
    JsonArray rows = rows(q);
    for (int i = 0; i < Math.min(n, rows.size()); i++) {
      JsonObject r = rows.get(i).getAsJsonObject();
      String k = str(r, key);
      if (k.length() > 16 && k.contains("T")) {
        k = k.substring(11, 16);  // ISO timestamp -> HH:mm (UTC)
      }
      sb.append(i > 0 ? ", " : "").append(k).append(": ").append(str(r, value));
    }
    if (rows.size() > n) {
      sb.append(", ... (").append(rows.size()).append(" rows)");
    }
    return sb.toString();
  }

  private static String joinRange(JsonObject q) {
    StringBuilder sb = new StringBuilder();
    for (JsonElement e : rows(q)) {
      JsonObject r = e.getAsJsonObject();
      sb.append(sb.length() > 0 ? ", " : "").append(str(r, "min_runs")).append('-')
          .append(str(r, "max_runs")).append(" runs: ").append(str(r, "skiers"));
    }
    return sb.toString();
  }

  private static JsonArray rows(JsonObject q) {
    return q.getAsJsonArray("rows");
  }

  private static JsonObject firstRow(JsonObject q) {
    JsonArray rows = rows(q);
    return rows.size() == 0 ? null : rows.get(0).getAsJsonObject();
  }

  private static String param(JsonObject q, String name) {
    return q.getAsJsonObject("params").get(name).getAsString();
  }

  private static String str(JsonObject o, String key) {
    JsonElement e = o == null ? null : o.get(key);
    return e == null || e.isJsonNull() ? "-" : e.getAsString();
  }
}
