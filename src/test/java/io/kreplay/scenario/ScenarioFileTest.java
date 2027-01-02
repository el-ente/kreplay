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
      assertThat(reader.header().topics().get(0).partitions().keySet()).containsExactly(0, 1);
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
      ScenarioFormat.writeRecord(out, record(7, 0, 3, "k", "v", List.of()), 1);
      out.writeByte(ScenarioFormat.END_MARKER);
      out.writeLong(1);
    }
    try (ScenarioReader reader = new ScenarioReader(file)) {
      assertThat(reader.version()).isEqualTo(1);
      assertThat(reader.header().source()).isEqualTo("old");
      assertThat(reader.header().topicNames()).containsExactly("old");
      assertThat(reader.header().topics().get(0).partitions()).isEmpty();
      assertThat(readAll(reader))
          .singleElement()
          .extracting(ScenarioRecord::topicIndex)
          .isEqualTo(0);
    }
  }

  /** The fixture was written by kreplay's format version 2 code (commit 3af3379 on main). */
  @Test
  void readsVersionTwoFilesWrittenByThePreviousRelease() throws Exception {
    Path file = Path.of(getClass().getResource("/scenarios/orders-v2.krpl").toURI());
    try (ScenarioReader reader = new ScenarioReader(file)) {
      assertThat(reader.version()).isEqualTo(2);
      ScenarioHeader header = reader.header();
      assertThat(header.source()).isEqualTo("orders");
      assertThat(header.timestampType()).isEqualTo("CreateTime");
      assertThat(header.topics())
          .singleElement()
          .satisfies(
              topic -> {
                assertThat(topic.name()).isEqualTo("orders");
                assertThat(topic.timestampType()).isEqualTo("CreateTime");
                assertThat(topic.partitions())
                    .containsEntry(0, new ScenarioHeader.OffsetRange(10, 12, 3))
                    .containsEntry(1, new ScenarioHeader.OffsetRange(4, 5, 2));
              });
      List<ScenarioRecord> records = readAll(reader);
      assertThat(records).hasSize(5).allSatisfy(r -> assertThat(r.topicIndex()).isZero());
      assertThat(records).extracting(ScenarioRecord::offset).containsExactly(10L, 4L, 11L, 5L, 12L);
      assertThat(records.get(3).value()).isEqualTo(bytes("value-3"));
      assertThat(records.get(3).headers().get(0).value()).isEqualTo(bytes("o3"));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"multi.krpl", "multi.krpl.gz"})
  void roundTripsSeveralTopicsOnOneTimeline(String name) throws IOException {
    Path file = dir.resolve(name);
    ScenarioHeader header =
        new ScenarioHeader(
            "orders,payments",
            "Mixed",
            Instant.ofEpochMilli(1_700_000_000_000L),
            List.of(
                new ScenarioHeader.Topic(
                    "orders",
                    "CreateTime",
                    java.util.Map.of(0, new ScenarioHeader.OffsetRange(0, 1, 2))),
                new ScenarioHeader.Topic(
                    "payments",
                    "LogAppendTime",
                    java.util.Map.of(2, new ScenarioHeader.OffsetRange(7, 7, 1)))));
    List<ScenarioRecord> records =
        List.of(
            new ScenarioRecord(10, 0, 0, bytes("a"), bytes("1"), List.of(), 0),
            new ScenarioRecord(10, 2, 7, bytes("b"), bytes("2"), List.of(), 1),
            new ScenarioRecord(15, 0, 1, bytes("c"), bytes("3"), List.of(), 0));
    try (ScenarioWriter writer = new ScenarioWriter(file, header)) {
      for (ScenarioRecord r : records) {
        writer.append(r);
      }
      writer.commit();
    }
    try (ScenarioReader reader = new ScenarioReader(file)) {
      assertThat(reader.version()).isEqualTo(ScenarioFormat.VERSION);
      assertThat(reader.header()).isEqualTo(header);
      assertThat(reader.header().topicNames()).containsExactly("orders", "payments");
      List<ScenarioRecord> read = readAll(reader);
      assertThat(read).extracting(ScenarioRecord::topicIndex).containsExactly(0, 1, 0);
      for (int i = 0; i < records.size(); i++) {
        assertSameRecord(read.get(i), records.get(i));
      }
    }
  }

  @Test
  void rejectsRecordsOfTopicsTheHeaderDoesNotList() throws IOException {
    try (ScenarioWriter writer = new ScenarioWriter(dir.resolve("s.krpl"), HEADER)) {
      assertThatThrownBy(() -> writer.append(new ScenarioRecord(1, 0, 0, null, null, List.of(), 1)))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("topic 1");
    }
  }

  @Test
  void detectsRecordsReferringToMissingTopics() throws IOException {
    Path file = dir.resolve("bad.krpl");
    try (var out = new java.io.DataOutputStream(Files.newOutputStream(file))) {
      ScenarioFormat.writeHeader(out, HEADER);
      out.writeByte(ScenarioFormat.RECORD_MARKER);
      ScenarioFormat.writeRecord(out, new ScenarioRecord(1, 0, 0, null, null, List.of(), 3));
      out.writeByte(ScenarioFormat.END_MARKER);
      out.writeLong(1);
    }
    try (ScenarioReader reader = new ScenarioReader(file)) {
      assertThatThrownBy(reader::next)
          .isInstanceOf(IOException.class)
          .hasMessageContaining("refers to topic 3");
    }
  }

  @Test
  void olderVersionsCannotStoreATopicIndex() {
    assertThatThrownBy(
            () ->
                ScenarioFormat.writeRecord(
                    new java.io.DataOutputStream(java.io.OutputStream.nullOutputStream()),
                    new ScenarioRecord(1, 0, 0, null, null, List.of(), 1),
                    2))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void headerNeedsDistinctTopics() {
    Instant now = Instant.now();
    assertThatThrownBy(() -> new ScenarioHeader("x", "CreateTime", now, List.of()))
        .isInstanceOf(IllegalArgumentException.class);
    ScenarioHeader.Topic a = new ScenarioHeader.Topic("a", "CreateTime", java.util.Map.of());
    assertThatThrownBy(() -> new ScenarioHeader("a,a", "CreateTime", now, List.of(a, a)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("appears twice");
  }

  @Test
  void replayOrderBreaksTimestampTiesByTopicThenPartitionThenOffset() {
    ScenarioRecord t1 = new ScenarioRecord(5, 0, 9, null, null, List.of(), 1);
    ScenarioRecord t0p1 = new ScenarioRecord(5, 1, 0, null, null, List.of(), 0);
    ScenarioRecord t0p0 = new ScenarioRecord(5, 0, 3, null, null, List.of(), 0);
    ScenarioRecord earlier = new ScenarioRecord(4, 9, 9, null, null, List.of(), 1);
    List<ScenarioRecord> sorted = new ArrayList<>(List.of(t1, t0p1, t0p0, earlier));
    sorted.sort(ScenarioRecord.REPLAY_ORDER);
    assertThat(sorted).containsExactly(earlier, t0p0, t0p1, t1);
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
