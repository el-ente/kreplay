package io.kreplay.replay;

import java.util.concurrent.TimeUnit;
import org.HdrHistogram.Histogram;

/** Records non-negative durations in nanoseconds and summarizes them in microseconds. */
public final class LatencyStats {
  static final long MAX_TRACKABLE_NANOS = TimeUnit.HOURS.toNanos(1);

  private final Histogram histogram = new Histogram(MAX_TRACKABLE_NANOS, 3);

  /**
   * Records a duration. Negative values are clamped to zero, huge ones to the trackable maximum.
   */
  public void record(long nanos) {
    histogram.recordValue(clamp(nanos));
  }

  /** Records the same duration {@code count} times. */
  public void record(long nanos, long count) {
    histogram.recordValueWithCount(clamp(nanos), count);
  }

  static long clamp(long nanos) {
    return Math.min(Math.max(nanos, 0), MAX_TRACKABLE_NANOS);
  }

  public long count() {
    return histogram.getTotalCount();
  }

  public Summary summary() {
    return summarize(histogram);
  }

  static Summary summarize(Histogram histogram) {
    if (histogram.getTotalCount() == 0) {
      return new Summary(0, 0, 0, 0, 0, 0, 0, 100.0);
    }
    return new Summary(
        histogram.getTotalCount(),
        micros(histogram.getMean()),
        micros(histogram.getValueAtPercentile(50)),
        micros(histogram.getValueAtPercentile(90)),
        micros(histogram.getValueAtPercentile(99)),
        micros(histogram.getValueAtPercentile(99.9)),
        micros(histogram.getMaxValue()),
        histogram.getPercentileAtOrBelowValue(TimeUnit.MILLISECONDS.toNanos(1)));
  }

  private static double micros(double nanos) {
    return Math.round(nanos / 10.0) / 100.0;
  }

  /**
   * Distribution summary. Durations are in microseconds.
   *
   * @param withinOneMsPercent share of samples at or below one millisecond, in percent
   */
  public record Summary(
      long count,
      double meanMicros,
      double p50Micros,
      double p90Micros,
      double p99Micros,
      double p999Micros,
      double maxMicros,
      double withinOneMsPercent) {}
}
