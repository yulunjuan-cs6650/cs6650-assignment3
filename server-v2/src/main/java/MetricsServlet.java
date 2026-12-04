import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import db.MetricsDao;
import model.ResponseMsg;

import javax.servlet.ServletException;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.sql.DataSource;
import java.io.IOException;
import java.sql.SQLException;
import java.util.Map;

// GET /metrics -> JSON with the results and timings of the core and analytics queries.
// The client calls it once after the load test and logs the result.
// Optional query parameters (defaults in brackets):
//   countOnly [false]  return only the row count and newest timestamps (fast; for polling)
//   refresh [true]   refresh the materialized views first
//   resortID [1], dayID [1]   for the Q2 leaderboard
//   skierID [most active skier]   for Q1 and Q3
//   topN [10]        size of the most-active skier/resort lists
//   windowSec [60]   Q4 window, ending at the newest swipe
public class MetricsServlet extends HttpServlet {
  // Compact JSON; the client prints a summary table and saves the full JSON pretty-printed
  private final Gson gson = new GsonBuilder().serializeNulls().create();
  private MetricsDao dao;

  @Override
  public void init() throws ServletException {
    dao = new MetricsDao((DataSource) getServletContext().getAttribute(AppLifecycle.DATASOURCE_ATTR));
  }

  @Override
  protected void doGet(HttpServletRequest req, HttpServletResponse res) throws IOException {
    res.setContentType("application/json");
    res.setCharacterEncoding("UTF-8");
    try {
      if ("true".equalsIgnoreCase(req.getParameter("countOnly"))) {
        res.setStatus(HttpServletResponse.SC_OK);
        res.getWriter().write(gson.toJson(dao.dataset()));
        return;
      }
      boolean refresh = !"false".equalsIgnoreCase(req.getParameter("refresh"));
      int resortId = intParam(req, "resortID", 1);
      int dayId = intParam(req, "dayID", 1);
      int topN = intParam(req, "topN", 10);
      int windowSec = intParam(req, "windowSec", 60);
      String skier = req.getParameter("skierID");
      Integer skierId = skier == null ? null : Integer.valueOf(skier);

      Map<String, Object> metrics = dao.collect(refresh, resortId, dayId, topN, skierId, windowSec);
      metrics.put("server", AppLifecycle.SERVER_ID);
      res.setStatus(HttpServletResponse.SC_OK);
      res.getWriter().write(gson.toJson(metrics));
    } catch (NumberFormatException e) {
      res.setStatus(HttpServletResponse.SC_BAD_REQUEST);
      res.getWriter().write(gson.toJson(new ResponseMsg("invalid parameter: " + e.getMessage())));
    } catch (SQLException e) {
      System.out.println("Metrics query failed: " + e.getMessage());
      res.setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
      res.getWriter().write(gson.toJson(new ResponseMsg("database unavailable: " + e.getMessage())));
    }
  }

  private static int intParam(HttpServletRequest req, String name, int defaultValue) {
    String v = req.getParameter(name);
    return v == null ? defaultValue : Integer.parseInt(v);
  }
}
