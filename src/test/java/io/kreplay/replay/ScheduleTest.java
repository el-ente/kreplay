package io.kreplay.replay;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class ScheduleTest {
  @Test
  void mapsTimestampsToAnAbsoluteTimeline() {
    Schedule schedule = new Schedule(1_000, 500, 1.0);
    assertThat(schedule.targetNanos(500)).isEqualTo(1_000);
    assertThat(schedule.targetNanos(501)).isEqualTo(1_001_000);
    assertThat(schedule.targetNanos(1_500)).isEqualTo(1_000_001_000L);
  }

  @Test
  void scalesGapsBySpeed() {
    assertThat(new Schedule(0, 0, 2.0).targetNanos(10)).isEqualTo(5_000_000);
    assertThat(new Schedule(0, 0, 0.5).targetNanos(10)).isEqualTo(20_000_000);
  }

  @Test
  void spreadsRecordsWithinAMillisecond() {
    Schedule schedule = new Schedule(0, 0, 1.0);
    assertThat(schedule.targetNanos(3, 0, 4)).isEqualTo(3_000_000);
    assertThat(schedule.targetNanos(3, 1, 4)).isEqualTo(3_250_000);
    assertThat(schedule.targetNanos(3, 3, 4)).isEqualTo(3_750_000);
  }

  @Test
  void rejectsInvalidArguments() {
    assertThatThrownBy(() -> new Schedule(0, 0, 0)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new Schedule(0, 0, Double.NaN))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new Schedule(0, 0, 1).targetNanos(0, 2, 2))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
