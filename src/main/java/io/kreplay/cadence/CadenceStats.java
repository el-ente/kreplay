package io.kreplay.cadence;

import io.kreplay.replay.LatencyStats;
import java.util.HashMap;
import java.util.Map;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.HistogramIterationValue;

/**
 * Compares when replayed records reached the broker with when they were scheduled, in constant
 * memory regardless of how many records are measured.
 *
 * <p>For each record, the delay is its arrival time minus its scheduled time. A constant delay does
 * not change the cadence, so the cadence error is measured as each delay's distance from the median
 * delay (jitter), and as the change in delay between consecutive records of the same partition
 * (interval error: how much each gap was stretched or shrunk). Records of one partition are written
 * in the order they were sent, which is their schedule order. Partitions of different topics are
 * kept apart.
 */
public final class CadenceStats {
  private static final long MAX_MICROS = 3_600_000_000L;

  // Two histograms, so that precision stays relative to the delay near zero: one for delays at
  // or above zero and one for the size of negative delays (arrival stamped before the schedule,
  // which millisecond broker timestamps produce).
  private final Histogram positive = new Histogram(MAX_MICROS, 3);
  private final Histogram negative = new Histogram(MAX_MICROS, 3);
  private final LatencyStats intervalError = new LatencyStats();
  private final Map<Long, Long> previousDelay = new HashMap<>();
  private long count;
  private long minDelay = Long.MAX_VALUE;

  /** Adds one record of a single-topic measurement. Times are epoch microseconds. */
  public void add(int partition, long scheduledMicros, long arrivalMicros) {
    add(0, partition, scheduledMicros, arrivalMicros);
  }

  /** Adds one record of the topic with this index. Times are epoch microseconds. */
  public void add(int topicIndex, int partition, long scheduledMicros, long arrivalMicros) {
    long delay = arrivalMicros - scheduledMicros;
    if (delay >= 0) {
      positive.recordValue(Math.min(MAX_MICROS, delay));
    } else {
      negative.recordValue(Math.min(MAX_MICROS, -delay));
    }
    minDelay = Math.min(minDelay, delay);
    Long previous = previousDelay.put(((long) topicIndex << 32) | (partition & 0xFFFFFFFFL), delay);
    if (previous != null) {
      intervalError.record(Math.abs(delay - previous) * 1_000);
    }
    count++;
  }

  public long size() {
    return count;
  }

  /** Computes the summaries. */
  public Result compute() {
    if (count == 0) {
      LatencyStats.Summary empty = new LatencyStats().summary();
      return new Result(0, 0, 0, empty, empty, empty);
    }
    long median = median();
    LatencyStats delay = new LatencyStats();
    LatencyStats jitter = new LatencyStats();
    for (HistogramIterationValue v : positive.recordedValues()) {
      long d = positive.medianEquivalentValue(v.getValueIteratedTo());
      long n = v.getCountAtValueIteratedTo();
      delay.record(d * 1_000, n);
      jitter.record(Math.abs(d - median) * 1_000, n);
    }
    for (HistogramIterationValue v : negative.recordedValues()) {
      long d = -negative.medianEquivalentValue(v.getValueIteratedTo());
      long n = v.getCountAtValueIteratedTo();
      delay.record(0, n);
      jitter.record(Math.abs(d - median) * 1_000, n);
    }
    return new Result(
        count, minDelay, median, delay.summary(), jitter.summary(), intervalError.summary());
  }

  /** The median delay across both histograms, in microseconds. */
  private long median() {
    long negatives = negative.getTotalCount();
    long positives = positive.getTotalCount();
    long rank = (negatives + positives + 1) / 2; // 1-based rank of the median
    if (rank <= negatives) {
      // Ascending order lists negative delays from the most negative, so the rank-th value is
      // the (negatives - rank + 1)-th smallest magnitude.
      double percentile = 100.0 * (negatives - rank + 1) / negatives;
      return -negative.getValueAtPercentile(percentile);
    }
    return positive.getValueAtPercentile(100.0 * (rank - negatives) / positives);
  }

  /**
   * Cadence summaries. Durations are in microseconds; values derived from the delay histogram are
   * accurate to three significant digits.
   *
   * @param messages records compared
   * @param minDelayMicros smallest arrival delay (can be negative with millisecond timestamps)
   * @param medianDelayMicros median arrival delay
   * @param delay arrival delay, negative values counted as zero
   * @param jitter distance of each delay from the median
   * @param intervalError change in delay between consecutive records of the same partition
   */
  public record Result(
      long messages,
      long minDelayMicros,
      long medianDelayMicros,
      LatencyStats.Summary delay,
      LatencyStats.Summary jitter,
      LatencyStats.Summary intervalError) {}
}
