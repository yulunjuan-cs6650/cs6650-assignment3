package consumer;

import com.google.gson.Gson;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;

// Consumes one resort queue. The client library delivers a channel's messages one at a
// time, in order, so each resort's swipes are applied sequentially.
// The in-memory leaderboard is updated here (hot path); the database write happens behind
// it on the writer pool, and the message is acked only once its row is committed.
public class SwipeConsumer extends DefaultConsumer {
  private static final Gson gson = new Gson();

  private final Aggregator aggregator;
  private final LoadMonitor monitor;
  private final DbWriter dbWriter;

  public SwipeConsumer(Channel channel, Aggregator aggregator, LoadMonitor monitor, DbWriter dbWriter) {
    super(channel);
    this.aggregator = aggregator;
    this.monitor = monitor;
    this.dbWriter = dbWriter;
  }

  @Override
  public void handleDelivery(String consumerTag, Envelope envelope, AMQP.BasicProperties props, byte[] body)
      throws IOException {
    long tag = envelope.getDeliveryTag();
    PendingWrite write = null;
    for (int attempt = 1; attempt <= Config.MAX_PROCESS_ATTEMPTS && write == null; attempt++) {
      try {
        write = process(body, tag);
      } catch (Exception e) {
        System.out.println("Processing failed (attempt " + attempt + "): " + e.getMessage());
      }
    }
    if (write == null) {
      // Give up: requeue=false routes the message to the dead-letter queue for inspection
      getChannel().basicReject(tag, false);
      return;
    }
    try {
      dbWriter.submit(write);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      getChannel().basicNack(tag, false, true);  // shutting down: give it back to the queue
    }
  }

  private PendingWrite process(byte[] body, long tag) throws IOException {
    SwipeMessage m = gson.fromJson(new String(body, StandardCharsets.UTF_8), SwipeMessage.class);
    // Built first: it validates and converts every field, so a malformed message fails here
    Channel ch = getChannel();
    PendingWrite write = new PendingWrite(m, () -> ack(ch, tag), () -> reject(ch, tag));

    // Duplicates (redeliveries) are skipped by the aggregator but still go to the buffer:
    // the first copy may have been counted in memory but never committed. The database
    // insert is idempotent on eventId.
    List<LeaderboardMsg.Entry> top = aggregator.apply(m);
    if (top != null) {
      broadcast(m, top);
    }
    monitor.recordLag(System.currentTimeMillis() - write.eventMillis);
    return write;
  }

  // Called from a writer thread. If the channel was recovered in between, the ack fails or is
  // ignored, RabbitMQ redelivers the message, and the idempotent insert absorbs it.
  private static void ack(Channel ch, long tag) {
    try {
      ch.basicAck(tag, false);
    } catch (Exception e) {
      System.out.println("Ack failed (message will be redelivered): " + e.getMessage());
    }
  }

  private static void reject(Channel ch, long tag) {
    try {
      ch.basicReject(tag, false);
    } catch (Exception e) {
      System.out.println("Reject failed: " + e.getMessage());
    }
  }

  // Backplane: publish to the fanout exchange; every server-v2 instance receives it and
  // pushes to its own WebSocket subscribers. Routing key carries the resortID.
  private void broadcast(SwipeMessage m, List<LeaderboardMsg.Entry> top) throws IOException {
    LeaderboardMsg msg = new LeaderboardMsg(m.resortID, m.dayID, Instant.now().toString(), top);
    getChannel().basicPublish(Topology.LEADERBOARD_EXCHANGE, m.resortID, null,
        gson.toJson(msg).getBytes(StandardCharsets.UTF_8));
  }
}
