package io.kreplay.generate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.kreplay.scenario.ScenarioSummary;
import java.nio.file.Path;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SyntheticScenarioTest {
  @TempDir Path dir;

  @Test
  void generatesTheRequestedRate() throws Exception {
    Path file = dir.resolve("s.krpl");
    long count = SyntheticScenario.generate(options(2_500, 0, Duration.ZERO, Duration.ZERO), file);
    assertThat(count).isEqualTo(5_000);
    ScenarioSummary summary = ScenarioSummary.of(file);
    assertThat(summary.messages()).isEqualTo(5_000);
    assertThat(summary.peakPerMillisecond()).isEqualTo(3);
    assertThat(summary.partitions()).isEqualTo(3);
  }

  @Test
  void addsBursts() throws Exception {
    Path file = dir.resolve("b.krpl");
    // 2 s at 1k/s, with 100 ms bursts at 20k/s every 500 ms: 4 bursts.
    long count =
        SyntheticScenario.generate(
            options(1_000, 20_000, Duration.ofMillis(500), Duration.ofMillis(100)), file);
    assertThat(count).isEqualTo(1_600 + 4 * 2_000);
    assertThat(ScenarioSummary.of(file).peakPerMillisecond()).isEqualTo(20);
  }

  @Test
  void rejectsBurstsLongerThanTheirInterval() {
    assertThatThrownBy(() -> options(1, 1, Duration.ofMillis(10), Duration.ofMillis(20)))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private static SyntheticScenario.Options options(
      double rate, double burstRate, Duration every, Duration length) {
    return new SyntheticScenario.Options(
        rate, Duration.ofSeconds(2), burstRate, every, length, 16, 30, 3, 1);
  }
}
