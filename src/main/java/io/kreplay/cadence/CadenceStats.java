package io.kreplay.cadence;

import io.kreplay.replay.LatencyStats;
import java.util.Arrays;

/**
 * Compares when replayed records reached the broker with when they were scheduled.
 *
 * <p>For each record, the delay is its arrival time minus its scheduled time. A constant delay does
 * not change the cadence, so the cadence error is measured as the delay's deviation from its median
 * (jitter) and as the change in delay between consecutive records in schedule order (interval
 * error: how much each gap was stretched or shrunk).
 */
public final class CadenceStats {
  private static final int SCHEDULE_BITS = 40;
  private static final long DELAY_OFFSET = 1L << 23; // about 8.4 s either side
  private static final long DELAY_MASK = (1L << 24) - 1;

  private long[] scheduled = new long[1 << 12];
  private int[] delay = new int[1 << 12];
  private int size;

  /** Adds one record. Times are epoch microseconds. */
  public void add(long scheduledMicros, long arrivalMicros) {
    if (size == scheduled.length) {
      int capacity = Math.multiplyExact(size, 2);
      scheduled = Arrays.copyOf(scheduled, capacity);
      delay = Arrays.copyOf(delay, capacity);
    }
    long d = arrivalMicros - scheduledMicros;
    scheduled[size] = scheduledMicros;
    delay[size] = (int) Math.max(-DELAY_OFFSET, Math.min(DELAY_OFFSET - 1, d));
    size++;
  }

  public int size() {
    return size;
  }

  /** Computes the summaries. */
  public Result compute() {
    if (size == 0) {
      LatencyStats empty = new LatencyStats();
      return new Result(0, 0, 0, empty.summary(), empty.summary(), empty.summary());
    }
    long min = Long.MAX_VALUE;
    long max = Long.MIN_VALUE;
    for (int i = 0; i < size; i++) {
      min = Math.min(min, scheduled[i]);
      max = Math.max(max, scheduled[i]);
    }
    if (max - min >= 1L << SCHEDULE_BITS) {
      throw new IllegalStateException("Records span more than 12 days of schedule");
    }
    long[] packed = new long[size];
    int[] sortedDelays = Arrays.copyOf(delay, size);
    for (int i = 0; i < size; i++) {
      packed[i] = ((scheduled[i] - min) << 24) | (delay[i] + DELAY_OFFSET);
    }
    Arrays.sort(packed);
    Arrays.sort(sortedDelays);
    long median = sortedDelays[size / 2];

    LatencyStats delays = new LatencyStats();
    LatencyStats jitter = new LatencyStats();
    LatencyStats intervalError = new LatencyStats();
    long previous = 0;
    for (int i = 0; i < size; i++) {
      long d = (packed[i] & DELAY_MASK) - DELAY_OFFSET;
      delays.record(d * 1_000);
      jitter.record(Math.abs(d - median) * 1_000);
      if (i > 0) {
        intervalError.record(Math.abs(d - previous) * 1_000);
      }
      previous = d;
    }
    return new Result(
        size, sortedDelays[0], median, delays.summary(), jitter.summary(), intervalError.summary());
  }

  /**
   * Cadence summaries. Durations are in microseconds.
   *
   * @param messages records compared
   * @param minDelayMicros smallest arrival delay (can be negative with millisecond timestamps)
   * @param medianDelayMicros median arrival delay
   * @param delay arrival delay, negative values counted as zero
   * @param jitter distance of each delay from the median
   * @param intervalError change in delay between consecutive records in schedule order
   */
  public record Result(
      long messages,
      long minDelayMicros,
      long medianDelayMicros,
      LatencyStats.Summary delay,
      LatencyStats.Summary jitter,
      LatencyStats.Summary intervalError) {}
}
