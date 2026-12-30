package io.kreplay.scenario;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ScenarioFileTest {
  private static final ScenarioHeader HEADER =
      new ScenarioHeader("orders", "CreateTime", Instant.ofEpochMilli(1_700_000_000_000L));

  @TempDir Path dir;

  @ParameterizedTest
  @ValueSource(strings = {"scenario.krpl", "scenario.krpl.gz"})
  void roundTripsRecordsAndHeader(String name) throws IOException {
    Path file = dir.resolve(name);
    List<ScenarioRecord> records =
        List.of(
            record(10, 0, 0, "k1", "v1", List.of(new ScenarioRecord.Header("h", bytes("x")))),
            new ScenarioRecord(10, 1, 5, null, null, List.of(new ScenarioRecord.Header("n", null))),
            record(12, 2, 7, "k3", "", List.of()));
    write(file, records);

    try (ScenarioReader reader = new ScenarioReader(file)) {
      assertThat(reader.header()).isEqualTo(HEADER);
      List<ScenarioRecord> read = readAll(reader);
      assertThat(read).hasSize(3);
      for (int i = 0; i < records.size(); i++) {
        assertSameRecord(read.get(i), records.get(i));
      }
      assertThat(reader.next()).isNull();
    }
  }

  @Test
  void roundTripsPartitionOffsetRanges() throws IOException {
    Path file = dir.resolve("ranges.krpl");
    ScenarioHeader header =
        new ScenarioHeader(
            "orders",
            "CreateTime",
            Instant.ofEpochMilli(1_700_000_000_000L),
            java.util.Map.of(
                1, new ScenarioHeader.OffsetRange(100, 199, 100),
                0, new ScenarioHeader.OffsetRange(5, 5, 1)));
    try (ScenarioWriter writer = new ScenarioWriter(file, header)) {
      writer.commit();
    }
    try (ScenarioReader reader = new ScenarioReader(file)) {
      assertThat(reader.header()).isEqualTo(header);
      assertThat(reader.header().partitions().keySet()).containsExactly(0, 1);
    }
  }

  @Test
  void readsVersionOneFiles() throws IOException {
    Path file = dir.resolve("v1.krpl");
    try (var out = new java.io.DataOutputStream(Files.newOutputStream(file))) {
      out.writeInt(ScenarioFormat.MAGIC);
      out.writeInt(1);
      out.writeUTF("old");
      out.writeUTF("CreateTime");
      out.writeLong(1_700_000_000_000L);
      out.writeByte(ScenarioFormat.RECORD_MARKER);
      ScenarioFormat.writeRecord(out, record(7, 0, 3, "k", "v", List.of()));
      out.writeByte(ScenarioFormat.END_MARKER);
      out.writeLong(1);
    }
    try (ScenarioReader reader = new ScenarioReader(file)) {
      assertThat(reader.header().source()).isEqualTo("old");
      assertThat(reader.header().partitions()).isEmpty();
      assertThat(readAll(reader)).hasSize(1);
    }
  }

  @Test
  void rejectsRecordsOutOfTimestampOrder() throws IOException {
    try (ScenarioWriter writer = new ScenarioWriter(dir.resolve("s.krpl"), HEADER)) {
      writer.append(record(5, 0, 0, "a", "a", List.of()));
      assertThatThrownBy(() -> writer.append(record(4, 0, 1, "b", "b", List.of())))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("timestamp order");
    }
  }

  @Test
  void leavesNoFileWhenNotCommitted() throws IOException {
    Path file = dir.resolve("s.krpl");
    try (ScenarioWriter writer = new ScenarioWriter(file, HEADER)) {
      writer.append(record(1, 0, 0, "a", "a", List.of()));
    }
    assertThat(file).doesNotExist();
    try (var listing = Files.list(dir)) {
      assertThat(listing).isEmpty();
    }
  }

  @Test
  void detectsTruncatedFile() throws IOException {
    Path file = dir.resolve("s.krpl");
    write(
        file, List.of(record(1, 0, 0, "a", "a", List.of()), record(2, 0, 1, "b", "b", List.of())));
    byte[] content = Files.readAllBytes(file);
    Files.write(file, Arrays.copyOf(content, content.length - 12));

    try (ScenarioReader reader = new ScenarioReader(file)) {
      assertThatThrownBy(() -> readAll(reader)).isInstanceOf(EOFException.class);
    }
  }

  @Test
  void rejectsFilesThatAreNotScenarios() throws IOException {
    Path file = dir.resolve("other.bin");
    Files.writeString(file, "definitely not a scenario");
    assertThatThrownBy(() -> new ScenarioReader(file).close())
        .isInstanceOf(IOException.class)
        .hasMessageContaining("not a kreplay scenario");
  }

  private void write(Path file, List<ScenarioRecord> records) throws IOException {
    try (ScenarioWriter writer = new ScenarioWriter(file, HEADER)) {
      for (ScenarioRecord r : records) {
        writer.append(r);
      }
      writer.commit();
    }
  }

  static List<ScenarioRecord> readAll(ScenarioReader reader) throws IOException {
    List<ScenarioRecord> out = new ArrayList<>();
    ScenarioRecord r;
    while ((r = reader.next()) != null) {
      out.add(r);
    }
    return out;
  }

  static ScenarioRecord record(
      long ts,
      int partition,
      long offset,
      String key,
      String value,
      List<ScenarioRecord.Header> h) {
    return new ScenarioRecord(ts, partition, offset, bytes(key), bytes(value), h);
  }

  static byte[] bytes(String s) {
    return s == null ? null : s.getBytes(StandardCharsets.UTF_8);
  }

  static void assertSameRecord(ScenarioRecord actual, ScenarioRecord expected) {
    assertThat(actual.timestamp()).isEqualTo(expected.timestamp());
    assertThat(actual.partition()).isEqualTo(expected.partition());
    assertThat(actual.offset()).isEqualTo(expected.offset());
    assertThat(actual.key()).isEqualTo(expected.key());
    assertThat(actual.value()).isEqualTo(expected.value());
    assertThat(actual.headers()).hasSameSizeAs(expected.headers());
    for (int i = 0; i < expected.headers().size(); i++) {
      assertThat(actual.headers().get(i).key()).isEqualTo(expected.headers().get(i).key());
      assertThat(actual.headers().get(i).value()).isEqualTo(expected.headers().get(i).value());
    }
  }
}
