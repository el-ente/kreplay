package io.kreplay.cadence;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class CadenceStatsTest {
  @Test
  void constantDelayHasNoCadenceError() {
    CadenceStats stats = new CadenceStats();
    for (int i = 0; i < 100; i++) {
      long scheduled = 1_000_000_000L + i * 1_000L;
      stats.add(scheduled, scheduled + 2_500);
    }
    CadenceStats.Result r = stats.compute();
    assertThat(r.messages()).isEqualTo(100);
    assertThat(r.medianDelayMicros()).isEqualTo(2_500);
    assertThat(r.jitter().maxMicros()).isZero();
    assertThat(r.intervalError().maxMicros()).isZero();
  }

  @Test
  void measuresJitterAndIntervalErrorInScheduleOrder() {
    CadenceStats stats = new CadenceStats();
    // Added out of order, as records from different partitions arrive.
    stats.add(3_000, 3_100); // delay 100
    stats.add(1_000, 1_100); // delay 100
    stats.add(2_000, 4_100); // delay 2100: this gap was stretched by 2 ms
    stats.add(4_000, 4_100); // delay 100
    CadenceStats.Result r = stats.compute();
    assertThat(r.medianDelayMicros()).isEqualTo(100);
    assertThat(r.jitter().maxMicros()).isBetween(1_995.0, 2_005.0);
    // Schedule order: 100, 2100, 100, 100 -> interval errors 2000, 2000, 0.
    assertThat(r.intervalError().count()).isEqualTo(3);
    assertThat(r.intervalError().p50Micros()).isBetween(1_995.0, 2_005.0);
    assertThat(r.intervalError().withinOneMsPercent()).isBetween(33.0, 34.0);
  }

  @Test
  void handlesNegativeDelaysAndNoRecords() {
    CadenceStats stats = new CadenceStats();
    assertThat(stats.compute().messages()).isZero();
    stats.add(5_000, 4_600);
    stats.add(6_000, 5_600);
    CadenceStats.Result r = stats.compute();
    assertThat(r.minDelayMicros()).isEqualTo(-400);
    assertThat(r.jitter().maxMicros()).isZero();
  }
}
