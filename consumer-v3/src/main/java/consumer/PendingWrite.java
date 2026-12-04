package consumer;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;

// One swipe waiting in the write-behind buffer, already converted to column types.
// onPersisted / onFailed ack or dead-letter the RabbitMQ message once the batch is done.
public final class PendingWrite {
  final UUID eventId;
  final int skierId;
  final short resortId;
  final short dayId;
  final short liftId;
  final short rideTime;
  final short vertical;
  final Timestamp eventTs;
  final long eventMillis;
  final Runnable onPersisted;
  final Runnable onFailed;

  // Throws on malformed fields, so bad messages are rejected before they reach the buffer
  public PendingWrite(SwipeMessage m, Runnable onPersisted, Runnable onFailed) {
    this.eventId = UUID.fromString(m.eventId);
    this.skierId = Integer.parseInt(m.skierID);
    this.resortId = Short.parseShort(m.resortID);
    this.dayId = Short.parseShort(m.dayID);
    this.liftId = Short.parseShort(m.liftID);
    this.rideTime = (short) m.time;
    this.vertical = (short) m.vertical;
    Instant ts = Instant.parse(m.timestamp);
    this.eventTs = Timestamp.from(ts);
    this.eventMillis = ts.toEpochMilli();
    this.onPersisted = onPersisted;
    this.onFailed = onFailed;
  }
}
