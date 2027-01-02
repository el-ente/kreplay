package io.kreplay.cadence;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class CadenceStatsTest {
  @Test
  void constantDelayHasNoCadenceError() {
    CadenceStats stats = new CadenceStats();
    for (int i = 0; i < 100; i++) {
      long scheduled = 1_000_000_000L + i * 1_000L;
      stats.add(i % 3, scheduled, scheduled + 2_500);
    }
    CadenceStats.Result r = stats.compute();
    assertThat(r.messages()).isEqualTo(100);
    assertThat(r.medianDelayMicros()).isBetween(2_498L, 2_502L);
    assertThat(r.jitter().maxMicros()).isLessThan(5.0);
    assertThat(r.intervalError().maxMicros()).isZero();
    assertThat(r.intervalError().count()).isEqualTo(97);
  }

  @Test
  void measuresJitterAndIntervalErrorPerPartition() {
    CadenceStats stats = new CadenceStats();
    // Partition 0 in send order: delays 100, 2100, 100, 100 -> one gap stretched, one shrunk.
    stats.add(0, 1_000, 1_100);
    stats.add(1, 1_500, 1_600); // another partition, delay 100
    stats.add(0, 2_000, 4_100);
    stats.add(0, 3_000, 3_100);
    stats.add(0, 4_000, 4_100);
    CadenceStats.Result r = stats.compute();
    assertThat(r.medianDelayMicros()).isBetween(99L, 101L);
    assertThat(r.jitter().maxMicros()).isBetween(1_990.0, 2_010.0);
    assertThat(r.intervalError().count()).isEqualTo(3);
    assertThat(r.intervalError().p50Micros()).isBetween(1_995.0, 2_005.0);
    assertThat(r.intervalError().withinOneMsPercent()).isBetween(33.0, 34.0);
  }

  @Test
  void handlesNegativeDelaysAndNoRecords() {
    CadenceStats stats = new CadenceStats();
    assertThat(stats.compute().messages()).isZero();
    stats.add(0, 5_000, 4_600);
    stats.add(0, 6_000, 5_600);
    CadenceStats.Result r = stats.compute();
    assertThat(r.minDelayMicros()).isEqualTo(-400);
    assertThat(r.medianDelayMicros()).isBetween(-401L, -399L);
    assertThat(r.jitter().maxMicros()).isLessThan(2.0);
  }

  @Test
  void usesConstantMemoryForManyRecords() {
    CadenceStats stats = new CadenceStats();
    for (int i = 0; i < 2_000_000; i++) {
      stats.add(i % 6, i * 100L, i * 100L + 300 + (i % 7));
    }
    CadenceStats.Result r = stats.compute();
    assertThat(r.messages()).isEqualTo(2_000_000);
    assertThat(r.jitter().p99Micros()).isLessThan(10.0);
  }

  @Test
  void keepsPartitionsOfDifferentTopicsApart() {
    CadenceStats stats = new CadenceStats();
    // Partition 0 of two topics, interleaved: each topic's own gaps are exact, so no interval
    // error, even though the two topics have different constant delays.
    for (int i = 0; i < 100; i++) {
      stats.add(0, 0, i * 1_000L, i * 1_000L + 100);
      stats.add(1, 0, i * 1_000L + 500, i * 1_000L + 500 + 2_100);
    }
    CadenceStats.Result result = stats.compute();
    assertThat(result.messages()).isEqualTo(200);
    assertThat(result.intervalError().maxMicros()).isLessThan(1.0);
  }
}
