package io.kreplay.replay;

/**
 * Maps record timestamps onto an absolute replay timeline:
 *
 * <pre>send_at = start + (timestamp - first_timestamp) / speed</pre>
 *
 * Every target is computed from the run's start, so a late send never delays the ones after it and
 * error does not accumulate.
 */
public final class Schedule {
  private static final double NANOS_PER_MILLI = 1_000_000.0;

  private final long startNanos;
  private final long firstTimestampMillis;
  private final double nanosPerScenarioMilli;

  public Schedule(long startNanos, long firstTimestampMillis, double speed) {
    if (!(speed > 0) || Double.isInfinite(speed)) {
      throw new IllegalArgumentException("speed must be a positive finite number: " + speed);
    }
    this.startNanos = startNanos;
    this.firstTimestampMillis = firstTimestampMillis;
    this.nanosPerScenarioMilli = NANOS_PER_MILLI / speed;
  }

  /** Target send time, in {@link System#nanoTime()} units, for a record with this timestamp. */
  public long targetNanos(long timestampMillis) {
    return startNanos
        + Math.round((timestampMillis - firstTimestampMillis) * nanosPerScenarioMilli);
  }

  /**
   * Target send time for the {@code index}-th of {@code count} records sharing one millisecond,
   * spread evenly across that (scaled) millisecond.
   */
  public long targetNanos(long timestampMillis, int index, int count) {
    if (count <= 0 || index < 0 || index >= count) {
      throw new IllegalArgumentException("index " + index + " out of range for count " + count);
    }
    return targetNanos(timestampMillis) + Math.round(index * nanosPerScenarioMilli / count);
  }
}
