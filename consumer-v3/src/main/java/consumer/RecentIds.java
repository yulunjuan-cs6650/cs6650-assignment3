package consumer;

import java.util.HashSet;
import java.util.Set;

// Remembers the most recent eventIds for in-memory deduplication, with bounded memory.
// Two generations: when the current set reaches `capacity`, it becomes the previous one and a
// new set starts, so between `capacity` and 2 x `capacity` recent ids are kept (~180 bytes each).
// Assignment 3 endurance test: the original unbounded set grew ~180 bytes per swipe and would have
// exhausted the 1.2 GB heap after ~6.5M swipes. Redeliveries only concern unacked messages
// (at most 10 x PREFETCH in flight), so a window of the last few hundred thousand ids is enough;
// an older duplicate is still ignored by the database upsert (ON CONFLICT (event_id) DO NOTHING).
public class RecentIds {
  private final int capacity;
  private Set<String> current = new HashSet<>();
  private Set<String> previous = new HashSet<>();

  public RecentIds(int capacity) {
    this.capacity = capacity;
  }

  public synchronized boolean contains(String id) {
    return current.contains(id) || previous.contains(id);
  }

  public synchronized void add(String id) {
    if (current.size() >= capacity) {
      previous = current;
      current = new HashSet<>();
    }
    current.add(id);
  }

  public synchronized int size() {
    return current.size() + previous.size();
  }
}
