package io.kreplay.replay;

import java.time.Duration;
import java.util.Objects;

/**
 * Tuning for a replay run.
 *
 * @param speed replay speed factor (1 = real time, 2 = twice as fast)
 * @param spreadWithinMillisecond spread records that share a timestamp evenly across that
 *     millisecond instead of sending them back to back
 * @param spinThresholdNanos how long before each deadline the scheduler stops parking and spins
 * @param warmUp how long to exercise the scheduler before the timed run, so the JIT has compiled it
 * @param prefetchBytes approximate memory for decoded records kept ready ahead of the scheduler
 * @param reportInterval summarize lag per window of this length; {@link Duration#ZERO} for none
 */
public record ReplayOptions(
    double speed,
    boolean spreadWithinMillisecond,
    long spinThresholdNanos,
    Duration warmUp,
    long prefetchBytes,
    Duration reportInterval) {

  public ReplayOptions {
    if (!(speed > 0) || Double.isInfinite(speed)) {
      throw new IllegalArgumentException("speed must be a positive finite number: " + speed);
    }
    if (spinThresholdNanos < 0) {
      throw new IllegalArgumentException("spin threshold must not be negative");
    }
    Objects.requireNonNull(warmUp, "warmUp");
    if (warmUp.isNegative()) {
      throw new IllegalArgumentException("warm-up must not be negative");
    }
    if (prefetchBytes < 1) {
      throw new IllegalArgumentException("prefetch memory must be positive");
    }
    Objects.requireNonNull(reportInterval, "reportInterval");
    if (reportInterval.isNegative()) {
      throw new IllegalArgumentException("report interval must not be negative");
    }
  }

  public static ReplayOptions defaults() {
    return new ReplayOptions(
        1.0,
        false,
        PreciseWaiter.DEFAULT_SPIN_THRESHOLD_NANOS,
        Duration.ofSeconds(2),
        64L << 20,
        Duration.ZERO);
  }
}
