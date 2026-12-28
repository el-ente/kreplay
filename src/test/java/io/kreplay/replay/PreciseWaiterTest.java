package io.kreplay.replay;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import org.junit.jupiter.api.Test;

class PreciseWaiterTest {
  @Test
  void neverReturnsBeforeTheDeadlineAndUsuallyReturnsSoonAfter() {
    PreciseWaiter waiter = new PreciseWaiter(PreciseWaiter.DEFAULT_SPIN_THRESHOLD_NANOS);
    long[] overshoot = new long[500];
    for (int i = 0; i < overshoot.length; i++) {
      long deadline = System.nanoTime() + 300_000 + (i % 7) * 100_000;
      waiter.waitUntil(deadline);
      overshoot[i] = System.nanoTime() - deadline;
      assertThat(overshoot[i]).isGreaterThanOrEqualTo(0);
    }
    Arrays.sort(overshoot);
    // Generous bound: shared CI runners get descheduled, but the median must stay small.
    assertThat(overshoot[overshoot.length / 2]).isLessThan(500_000);
  }

  @Test
  void returnsImmediatelyForPastDeadlines() {
    PreciseWaiter waiter = new PreciseWaiter(0);
    long start = System.nanoTime();
    waiter.waitUntil(start - 1_000_000);
    assertThat(System.nanoTime() - start).isLessThan(50_000_000);
  }
}
