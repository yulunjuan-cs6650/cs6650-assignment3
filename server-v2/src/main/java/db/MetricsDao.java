package db;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

// Runs the core and analytics queries (database/queries.sql) and times each one.
// Called once after a load test, so simplicity matters more than speed here.
public class MetricsDao {
  private final DataSource dataSource;

  public MetricsDao(DataSource dataSource) {
    this.dataSource = dataSource;
  }

  // Light call for polling: row count and newest timestamps only (no refresh, no analytics).
  // The client uses it to wait until the write-behind consumer has persisted everything.
  public Map<String, Object> dataset() throws SQLException {
    Map<String, Object> out = new LinkedHashMap<>();
    try (Connection c = dataSource.getConnection()) {
      out.put("dataset", timed(c, null, DATASET_SQL));
    }
    return out;
  }

  private static final String DATASET_SQL =
      "SELECT COUNT(*) AS total_swipes, MIN(event_ts) AS first_swipe, MAX(event_ts) AS last_swipe, "
          + "MAX(written_at) AS last_written FROM swipes";

  public Map<String, Object> collect(boolean refresh, int resortId, int dayId, int topN,
      Integer skierParam, int windowSec) throws SQLException {
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("generatedAt", java.time.Instant.now().toString());

    // Materialized views are not maintained on write; bring them up to date first
    if (refresh) {
      long start = System.nanoTime();
      try (Connection c = dataSource.getConnection()) {
        c.setReadOnly(false);  // the pool is read-only; Hikari restores it when the connection returns
        try (Statement st = c.createStatement()) {
          st.execute("SELECT refresh_analytics()");
        }
      }
      out.put("refreshAnalyticsMs", millisSince(start));
    }

    try (Connection c = dataSource.getConnection()) {
      Map<String, Object> dataset = timed(c, null, DATASET_SQL);
      out.put("dataset", dataset);
      Map<String, Object> ds = firstRow(dataset);
      if (ds == null || ((Number) ds.get("total_swipes")).longValue() == 0) {
        out.put("message", "no swipes in the database yet");
        return out;
      }

      // Analytics first: the most active skier is the default sample for Q1/Q3 (most rows = worst case)
      Map<String, Object> analytics = new LinkedHashMap<>();
      analytics.put("swipesPerSecond", timed(c, null,
          "SELECT MAX(swipes) AS peak_per_second, ROUND(AVG(swipes), 1) AS avg_per_second, "
              + "COUNT(*) AS active_seconds FROM swipes_per_second"));
      analytics.put("swipesPerMinute", timed(c, null,
          "SELECT date_trunc('minute', second) AS minute, SUM(swipes) AS swipes "
              + "FROM swipes_per_second GROUP BY 1 ORDER BY 1"));
      Map<String, Object> topSkiers = timed(c, null,
          "SELECT skier_id, SUM(total_vertical) AS total_vertical, SUM(runs) AS runs "
              + "FROM skier_day_totals GROUP BY skier_id ORDER BY total_vertical DESC LIMIT ?", topN);
      analytics.put("mostActiveSkiers", topSkiers);
      analytics.put("mostActiveResorts", timed(c, null,
          "SELECT resort_id, SUM(runs) AS swipes, COUNT(DISTINCT skier_id) AS unique_skiers "
              + "FROM skier_day_totals GROUP BY resort_id ORDER BY swipes DESC LIMIT ?", topN));
      analytics.put("participationResortsVisited", timed(c, null,
          "SELECT resorts_visited, COUNT(*) AS skiers FROM (SELECT skier_id, COUNT(DISTINCT resort_id) "
              + "AS resorts_visited FROM skier_day_totals GROUP BY skier_id) t "
              + "GROUP BY resorts_visited ORDER BY resorts_visited"));
      analytics.put("participationRunsPerSkier", timed(c, null,
          "SELECT width_bucket(runs, 0, 50, 10) AS bucket, MIN(runs) AS min_runs, MAX(runs) AS max_runs, "
              + "COUNT(*) AS skiers FROM (SELECT skier_id, SUM(runs) AS runs FROM skier_day_totals "
              + "GROUP BY skier_id) t GROUP BY bucket ORDER BY bucket"));

      int skierId = skierParam != null ? skierParam
          : ((Number) firstRow(topSkiers).get("skier_id")).intValue();

      // Q4 window ends at the newest swipe, not now(): metrics run after the load test, when
      // the last minute of wall-clock time may hold no swipes at all
      Timestamp end = Timestamp.from(java.time.Instant.parse((String) ds.get("last_swipe")));
      Timestamp start = new Timestamp(end.getTime() - windowSec * 1000L);

      Map<String, Object> core = new LinkedHashMap<>();
      core.put("q1SkierStats", withParams(timed(c, 200,
          "SELECT resort_id, day_id, COUNT(*) AS runs, SUM(vertical) AS total_vertical, "
              + "mode() WITHIN GROUP (ORDER BY lift_id) AS favorite_lift, MAX(event_ts) AS last_ride "
              + "FROM swipes WHERE skier_id = ? GROUP BY GROUPING SETS ((resort_id, day_id), ()) "
              + "ORDER BY resort_id NULLS FIRST, day_id", skierId), "skierID", skierId));
      core.put("q2ResortLeaderboard", withParams(limitRows(timed(c, 100,
          "SELECT skier_id, total_vertical, runs FROM skier_day_totals WHERE resort_id = ? AND day_id = ? "
              + "ORDER BY total_vertical DESC LIMIT 100", resortId, dayId), 10),
          "resortID", resortId, "dayID", dayId, "topN", 100));
      core.put("q3SkierResorts", withParams(timed(c, 50,
          "SELECT resort_id, MAX(event_ts) AS last_activity FROM swipes WHERE skier_id = ? "
              + "GROUP BY resort_id ORDER BY last_activity DESC", skierId), "skierID", skierId));
      core.put("q4ActiveSkiers", withParams(timed(c, 500,
          "SELECT COUNT(*) AS active_skiers FROM (SELECT DISTINCT skier_id FROM swipes "
              + "WHERE event_ts > ? AND event_ts <= ?) t", start, end),
          "startTime", start.toInstant().toString(), "endTime", end.toInstant().toString(),
          "windowSec", windowSec));

      out.put("coreQueries", core);
      out.put("analytics", analytics);
    }
    return out;
  }

  // Runs one query and returns {elapsedMs, targetMs?, metTarget?, rows}
  private static Map<String, Object> timed(Connection c, Integer targetMs, String sql, Object... params)
      throws SQLException {
    long start = System.nanoTime();
    List<Map<String, Object>> rows = new ArrayList<>();
    try (PreparedStatement ps = c.prepareStatement(sql)) {
      for (int i = 0; i < params.length; i++) {
        ps.setObject(i + 1, params[i]);
      }
      try (ResultSet rs = ps.executeQuery()) {
        ResultSetMetaData md = rs.getMetaData();
        while (rs.next()) {
          Map<String, Object> row = new LinkedHashMap<>();
          for (int col = 1; col <= md.getColumnCount(); col++) {
            Object v = rs.getObject(col);
            if (v instanceof Timestamp) {
              v = ((Timestamp) v).toInstant().toString();
            }
            row.put(md.getColumnLabel(col), v);
          }
          rows.add(row);
        }
      }
    }
    double elapsed = millisSince(start);
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("elapsedMs", elapsed);
    if (targetMs != null) {
      result.put("targetMs", targetMs);
      result.put("metTarget", elapsed < targetMs);
    }
    result.put("rows", rows);
    return result;
  }

  // Note: timed() has already turned timestamps into ISO-8601 strings
  private static Map<String, Object> firstRow(Map<String, Object> result) {
    @SuppressWarnings("unchecked")
    List<Map<String, Object>> rows = (List<Map<String, Object>>) result.get("rows");
    return rows.isEmpty() ? null : rows.get(0);
  }

  // Q2 fetches the full top 100 (that is what the target is about) but logs only the first rows
  private static Map<String, Object> limitRows(Map<String, Object> result, int keep) {
    @SuppressWarnings("unchecked")
    List<Map<String, Object>> rows = (List<Map<String, Object>>) result.get("rows");
    result.put("rowCount", rows.size());
    result.put("rows", new ArrayList<>(rows.subList(0, Math.min(keep, rows.size()))));
    return result;
  }

  private static Map<String, Object> withParams(Map<String, Object> result, Object... kv) {
    Map<String, Object> params = new LinkedHashMap<>();
    for (int i = 0; i < kv.length; i += 2) {
      params.put((String) kv[i], kv[i + 1]);
    }
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("params", params);
    out.putAll(result);
    return out;
  }

  private static double millisSince(long startNanos) {
    return Math.round((System.nanoTime() - startNanos) / 10_000.0) / 100.0;  // 2 decimals
  }
}
