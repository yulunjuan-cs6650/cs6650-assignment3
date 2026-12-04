package consumer;

// CLOSED: writes go through. After CB_FAILURE_THRESHOLD consecutive connection failures it
// turns OPEN: writers wait instead of hammering a dead database. After CB_OPEN_MS one writer
// is let through as a trial (HALF_OPEN); success closes the breaker, failure re-opens it.
public class CircuitBreaker {
  public enum State { CLOSED, OPEN, HALF_OPEN }

  private final int threshold;
  private final long openMs;
  private State state = State.CLOSED;
  private int consecutiveFailures;
  private long openUntil;
  private long timesOpened;

  public CircuitBreaker(int threshold, long openMs) {
    this.threshold = threshold;
    this.openMs = openMs;
  }

  // Blocks while the breaker is open or another writer's trial is running
  public synchronized void acquire() throws InterruptedException {
    while (true) {
      if (state == State.CLOSED) {
        return;
      }
      long now = System.currentTimeMillis();
      if (state == State.OPEN && now >= openUntil) {
        state = State.HALF_OPEN;  // this caller runs the trial write
        System.out.println("Circuit breaker HALF_OPEN: trying the database again");
        return;
      }
      wait(state == State.OPEN ? Math.max(1, openUntil - now) : 1000);
    }
  }

  public synchronized void onSuccess() {
    consecutiveFailures = 0;
    if (state != State.CLOSED) {
      state = State.CLOSED;
      System.out.println("Circuit breaker CLOSED: database is back");
      notifyAll();
    }
  }

  public synchronized void onFailure() {
    consecutiveFailures++;
    if (state == State.HALF_OPEN || (state == State.CLOSED && consecutiveFailures >= threshold)) {
      state = State.OPEN;
      openUntil = System.currentTimeMillis() + openMs;
      timesOpened++;
      System.out.printf("Circuit breaker OPEN for %d ms after %d consecutive failures%n",
          openMs, consecutiveFailures);
      notifyAll();
    }
  }

  public synchronized State getState() {
    return state;
  }

  public synchronized long getTimesOpened() {
    return timesOpened;
  }
}
