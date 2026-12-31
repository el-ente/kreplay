package io.kreplay.replay;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class LatencyStatsTest {
  @Test
  void summarizesInMicroseconds() {
    LatencyStats stats = new LatencyStats();
    for (int i = 1; i <= 100; i++) {
      stats.record(i * 1_000L);
    }
    stats.record(-5); // clamped to zero
    LatencyStats.Summary summary = stats.summary();
    assertThat(summary.count()).isEqualTo(101);
    assertThat(summary.p50Micros()).isBetween(49.0, 51.0);
    assertThat(summary.maxMicros()).isBetween(99.9, 100.1);
    assertThat(summary.withinOneMsPercent()).isEqualTo(100.0);
  }

  @Test
  void reportsShareAboveOneMillisecond() {
    LatencyStats stats = new LatencyStats();
    for (int i = 0; i < 9; i++) {
      stats.record(10_000);
    }
    stats.record(5_000_000);
    assertThat(stats.summary().withinOneMsPercent()).isEqualTo(90.0);
  }

  @Test
  void quotesJsonStrings() {
    assertThat(io.kreplay.util.Json.quote("a\"b\\c\n")).isEqualTo("\"a\\\"b\\\\c\\n\"");
  }
}
