package db;

import model.SkierStats;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;

// Q1: a skier's total runs, total vertical and favorite lift, overall and per resort/day.
// GROUPING SETS returns the per resort-day rows and the overall row in one index lookup
// (idx_swipes_skier); the overall row has NULL resort_id and day_id and sorts first.
public class SkierStatsDao {
  private static final String SQL =
      "SELECT resort_id, day_id, COUNT(*) AS runs, SUM(vertical) AS vertical, "
          + "mode() WITHIN GROUP (ORDER BY lift_id) AS favorite_lift, MAX(event_ts) AS last_ride "
          + "FROM swipes WHERE skier_id = ? "
          + "GROUP BY GROUPING SETS ((resort_id, day_id), ()) "
          + "ORDER BY resort_id NULLS FIRST, day_id";

  private final DataSource dataSource;

  public SkierStatsDao(DataSource dataSource) {
    this.dataSource = dataSource;
  }

  // Returns null when the skier has no persisted swipes
  public SkierStats find(int skierId) throws SQLException {
    try (Connection c = dataSource.getConnection();
        PreparedStatement ps = c.prepareStatement(SQL)) {
      ps.setInt(1, skierId);
      try (ResultSet rs = ps.executeQuery()) {
        SkierStats stats = null;
        while (rs.next()) {
          if (rs.getObject("resort_id") == null) {  // overall row
            if (rs.getLong("runs") == 0) {
              return null;
            }
            stats = new SkierStats();
            stats.skierID = skierId;
            stats.totalRuns = rs.getLong("runs");
            stats.totalVertical = rs.getLong("vertical");
            stats.favoriteLift = rs.getInt("favorite_lift");
            Timestamp last = rs.getTimestamp("last_ride");
            stats.lastRide = last == null ? null : last.toInstant().toString();
          } else if (stats != null) {
            SkierStats.ResortDay rd = new SkierStats.ResortDay();
            rd.resortID = rs.getInt("resort_id");
            rd.dayID = rs.getInt("day_id");
            rd.runs = rs.getLong("runs");
            rd.vertical = rs.getLong("vertical");
            rd.favoriteLift = rs.getInt("favorite_lift");
            stats.byResortDay.add(rd);
          }
        }
        return stats;
      }
    }
  }
}
