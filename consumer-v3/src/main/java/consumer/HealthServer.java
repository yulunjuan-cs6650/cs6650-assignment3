package consumer;

import com.rabbitmq.client.Connection;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

// GET /health -> 200 while connected to RabbitMQ, 503 otherwise (used by the restart script)
public class HealthServer {
  private HttpServer server;

  // The database is reported but does not affect the status: a database outage is handled by
  // the circuit breaker, and restarting the consumer would not fix it.
  public void start(Connection connection, Aggregator aggregator, LoadMonitor monitor, DbWriter dbWriter)
      throws IOException {
    server = HttpServer.create(new InetSocketAddress(Config.HEALTH_PORT), 0);
    server.createContext("/health", exchange -> {
      boolean up = connection.isOpen();
      Runtime rt = Runtime.getRuntime();
      long heapUsedMb = (rt.totalMemory() - rt.freeMemory()) / (1024 * 1024);
      String body = String.format("{\"status\":\"%s\",\"swipesProcessed\":%d,\"queueDepth\":%d,"
              + "\"consumerThreads\":%d,\"persistP99LastIntervalMs\":%d,"
              + "\"jvm\":{\"heapUsedMb\":%d,\"heapTotalMb\":%d,\"heapMaxMb\":%d},\"db\":%s}",
          up ? "UP" : "DOWN", aggregator.getSwipesProcessed(), monitor.getLastDepth(),
          monitor.getConsumerThreads(), monitor.getLastIntervalPersistP99(),
          heapUsedMb, rt.totalMemory() / (1024 * 1024), rt.maxMemory() / (1024 * 1024),
          dbWriter.statsJson());
      byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
      exchange.getResponseHeaders().set("Content-Type", "application/json");
      exchange.sendResponseHeaders(up ? 200 : 503, bytes.length);
      try (OutputStream os = exchange.getResponseBody()) {
        os.write(bytes);
      }
    });
    server.start();
  }

  public void stop() {
    if (server != null) {
      server.stop(0);
    }
  }
}
