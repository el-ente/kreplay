package io.kreplay.replay;

import static org.assertj.core.api.Assertions.assertThat;

import io.kreplay.scenario.ScenarioHeader;
import io.kreplay.scenario.ScenarioRecord;
import io.kreplay.scenario.ScenarioWriter;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ReplayerTest {
  @TempDir Path dir;

  @Test
  void reproducesGapsAndOrder() throws Exception {
    long[] timestamps = {1_000, 1_000, 1_005, 1_020, 1_021, 1_100, 1_100, 1_100, 1_250};
    Path file = scenario(timestamps);
    RecordingSender sender = new RecordingSender();

    ReplayReport report = new Replayer(options(1.0, false)).replay(file, sender);

    assertThat(report.messages()).isEqualTo(timestamps.length);
    assertThat(report.failures()).isZero();
    assertThat(sender.sequence).containsExactly(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L);
    long start = sender.sendNanos.get(0);
    for (int i = 0; i < timestamps.length; i++) {
      long expected = (timestamps[i] - timestamps[0]) * 1_000_000;
      long actual = sender.sendNanos.get(i) - start;
      // Measured from the first send, which may itself be slightly late. Generous bounds keep the
      // test stable on busy CI machines; precision is measured by the benchmark, not here.
      assertThat(actual).isBetween(expected - 5_000_000, expected + 20_000_000);
    }
    assertThat(report.scenarioSpan()).isEqualTo(Duration.ofMillis(250));
  }

  @Test
  void speedFactorCompressesTheTimeline() throws Exception {
    Path file = scenario(new long[] {0, 200, 400});
    RecordingSender sender = new RecordingSender();

    ReplayReport report = new Replayer(options(4.0, false)).replay(file, sender);

    assertThat(report.scenarioSpan()).isEqualTo(Duration.ofMillis(100));
    long elapsed = sender.sendNanos.get(2) - sender.sendNanos.get(0);
    assertThat(elapsed).isBetween(99_000_000L, 130_000_000L);
  }

  @Test
  void spreadsSameMillisecondRecords() throws Exception {
    Path file = scenario(new long[] {0, 10, 10, 10, 10});
    RecordingSender sender = new RecordingSender();

    new Replayer(options(1.0, true)).replay(file, sender);

    long first = sender.sendNanos.get(1);
    long last = sender.sendNanos.get(4);
    assertThat(last - first).isGreaterThanOrEqualTo(740_000);
  }

  @Test
  void summarizesLagPerWindow() throws Exception {
    long[] timestamps = new long[61];
    for (int i = 0; i < timestamps.length; i++) {
      timestamps[i] = i * 10L;
    }
    Path file = scenario(timestamps);
    ReplayOptions options =
        new ReplayOptions(
            1.0, false, 200_000, Duration.ofMillis(50), 16_384, Duration.ofMillis(200));

    ReplayReport report = new Replayer(options).replay(file, new RecordingSender());

    assertThat(report.windows()).hasSizeBetween(3, 4);
    assertThat(report.windows().stream().mapToLong(w -> w.lag().count()).sum()).isEqualTo(61);
    assertThat(report.windows().get(1).start()).isEqualTo(Duration.ofMillis(200));
    assertThat(report.toJson()).contains("\"windows\": [{\"startSeconds\": 0.000");
    assertThat(report.toText()).contains("window");
  }

  @Test
  void stopsOnAFatalSenderError() throws Exception {
    long[] timestamps = new long[20];
    for (int i = 0; i < timestamps.length; i++) {
      timestamps[i] = i * 5L;
    }
    Path file = scenario(timestamps);
    RecordingSender sender =
        new RecordingSender() {
          @Override
          public Throwable fatalError() {
            return sequence.size() >= 2 ? new IllegalStateException("not authorized") : null;
          }
        };

    org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> new Replayer(options(1.0, false)).replay(file, sender))
        .hasMessageContaining("not authorized");
    assertThat(sender.sequence).hasSize(2);
  }

  @Test
  void handlesAnEmptyScenario() throws Exception {
    Path file = scenario(new long[0]);
    ReplayReport report = new Replayer(options(1.0, false)).replay(file, new RecordingSender());
    assertThat(report.messages()).isZero();
    assertThat(report.toJson()).contains("\"messages\": 0");
  }

  @Test
  void stopsWhenAsked() throws Exception {
    long[] timestamps = new long[50];
    for (int i = 0; i < timestamps.length; i++) {
      timestamps[i] = i * 100L;
    }
    Path file = scenario(timestamps);
    Replayer replayer = new Replayer(options(1.0, false));
    RecordingSender sender =
        new RecordingSender() {
          @Override
          public void send(ScenarioRecord record, long scheduledNanos, long sendNanos) {
            super.send(record, scheduledNanos, sendNanos);
            if (sequence.size() == 3) {
              replayer.requestStop();
            }
          }
        };

    ReplayReport report = replayer.replay(file, sender);

    assertThat(report.stopped()).isTrue();
    assertThat(report.messages()).isEqualTo(3);
  }

  private static ReplayOptions options(double speed, boolean spread) {
    return new ReplayOptions(speed, spread, 200_000, Duration.ofMillis(50), 16_384, Duration.ZERO);
  }

  private Path scenario(long[] timestamps) throws IOException {
    Path file = dir.resolve("s-" + System.nanoTime() + ".krpl");
    try (ScenarioWriter writer =
        new ScenarioWriter(file, new ScenarioHeader("test", "CreateTime", Instant.now()))) {
      for (int i = 0; i < timestamps.length; i++) {
        byte[] value = ByteBuffer.allocate(Long.BYTES).putLong(i).array();
        writer.append(new ScenarioRecord(timestamps[i], 0, i, null, value, List.of()));
      }
      writer.commit();
    }
    return file;
  }

  static class RecordingSender implements RecordSender {
    final List<Long> sequence = new ArrayList<>();
    final List<Long> sendNanos = new ArrayList<>();

    @Override
    public void prepare() {}

    @Override
    public void send(ScenarioRecord record, long scheduledNanos, long sendNanos) {
      sequence.add(ByteBuffer.wrap(record.value()).getLong());
      this.sendNanos.add(sendNanos);
    }

    @Override
    public void flush() {}

    @Override
    public long failures() {
      return 0;
    }

    @Override
    public void close() {}
  }
}
