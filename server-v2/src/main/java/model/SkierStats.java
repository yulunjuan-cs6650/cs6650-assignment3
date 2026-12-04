package model;

import java.util.ArrayList;
import java.util.List;

// JSON body of GET /skiers/{skierID}/stats
public class SkierStats {
  public int skierID;
  public long totalRuns;
  public long totalVertical;
  public int favoriteLift;
  public String lastRide;                 // event time of the newest persisted swipe
  public List<ResortDay> byResortDay = new ArrayList<>();
  // Read-your-own-writes: stats are read from the database, which the consumer fills
  // write-behind, so swipes accepted in the last moments may not be included yet
  public String source = "database";
  public String consistency = "eventual: may lag the newest swipes by the consumer flush interval plus queue delay";

  public static class ResortDay {
    public int resortID;
    public int dayID;
    public long runs;
    public long vertical;
    public int favoriteLift;
  }
}
