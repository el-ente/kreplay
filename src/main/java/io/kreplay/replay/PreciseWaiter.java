package io.kreplay.replay;

import java.util.concurrent.locks.LockSupport;

/**
 * Waits until a {@link System#nanoTime()} deadline with sub-millisecond precision.
 *
 * <p>Parking alone overshoots by tens of microseconds to a few milliseconds, depending on the OS
 * timer slack and load. Spinning the whole time is precise but burns a core. This waiter parks
 * until {@code spinThresholdNanos} before the deadline and spins for the rest.
 */
public final class PreciseWaiter {
  /** Default spin window: comfortably above Linux's default 50 µs timer slack. */
  public static final long DEFAULT_SPIN_THRESHOLD_NANOS = 200_000;

  private final long spinThresholdNanos;

  public PreciseWaiter(long spinThresholdNanos) {
    if (spinThresholdNanos < 0) {
      throw new IllegalArgumentException("spinThresholdNanos must not be negative");
    }
    this.spinThresholdNanos = spinThresholdNanos;
  }

  public long spinThresholdNanos() {
    return spinThresholdNanos;
  }

  /** Returns once {@code System.nanoTime() >= deadline}. Returns at once if already past it. */
  public void waitUntil(long deadline) {
    long remaining;
    while ((remaining = deadline - System.nanoTime()) > spinThresholdNanos) {
      LockSupport.parkNanos(remaining - spinThresholdNanos);
    }
    while (deadline - System.nanoTime() > 0) {
      Thread.onSpinWait();
    }
  }
}
