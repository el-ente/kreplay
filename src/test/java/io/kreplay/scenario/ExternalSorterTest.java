package io.kreplay.scenario;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ExternalSorterTest {
  @TempDir Path dir;

  @Test
  void sortsAcrossSpilledChunksAndCleansUp() throws IOException {
    Path tmp = Files.createDirectories(dir.resolve("tmp"));
    Random random = new Random(7);
    List<ScenarioRecord> input = new ArrayList<>();
    for (int i = 0; i < 5_000; i++) {
      input.add(
          ScenarioFileTest.record(
              random.nextInt(1_000), random.nextInt(4), i, "k" + i, "v" + i, List.of()));
    }
    Path output = dir.resolve("out.krpl");
    try (ExternalSorter sorter = new ExternalSorter(16 * 1024, tmp)) {
      for (ScenarioRecord r : input) {
        sorter.add(r);
      }
      assertThat(sorter.chunkCount()).isGreaterThan(1);
      try (ScenarioWriter writer =
          new ScenarioWriter(output, new ScenarioHeader("t", "CreateTime", Instant.now()))) {
        sorter.writeTo(writer);
        writer.commit();
      }
    }
    try (var listing = Files.list(tmp)) {
      assertThat(listing).isEmpty();
    }

    List<ScenarioRecord> sorted = new ArrayList<>(input);
    sorted.sort(ScenarioRecord.REPLAY_ORDER);
    try (ScenarioReader reader = new ScenarioReader(output)) {
      List<ScenarioRecord> read = ScenarioFileTest.readAll(reader);
      assertThat(read).hasSize(sorted.size());
      for (int i = 0; i < sorted.size(); i++) {
        assertThat(read.get(i).offset()).isEqualTo(sorted.get(i).offset());
      }
    }
  }

  @Test
  void breaksTimestampTiesByPartitionThenOffset() throws IOException {
    List<ScenarioRecord> out = new ArrayList<>();
    try (ExternalSorter sorter = new ExternalSorter(1 << 20, dir)) {
      sorter.add(ScenarioFileTest.record(5, 1, 3, "a", "a", List.of()));
      sorter.add(ScenarioFileTest.record(5, 0, 9, "b", "b", List.of()));
      sorter.add(ScenarioFileTest.record(5, 1, 2, "c", "c", List.of()));
      sorter.add(ScenarioFileTest.record(4, 2, 0, "d", "d", List.of()));
      Path output = dir.resolve("o.krpl");
      try (ScenarioWriter writer =
          new ScenarioWriter(output, new ScenarioHeader("t", "CreateTime", Instant.now()))) {
        sorter.writeTo(writer);
        writer.commit();
      }
      try (ScenarioReader reader = new ScenarioReader(output)) {
        out.addAll(ScenarioFileTest.readAll(reader));
      }
    }
    assertThat(out).extracting(r -> new String(r.key())).containsExactly("d", "b", "c", "a");
  }

  @Test
  void keepsTopicsThroughSpilledChunks() throws IOException {
    Path tmp = Files.createDirectory(dir.resolve("spill-topics"));
    java.util.Random random = new java.util.Random(7);
    List<ScenarioRecord> input = new ArrayList<>();
    for (int i = 0; i < 2_000; i++) {
      input.add(
          new ScenarioRecord(
              random.nextInt(500),
              random.nextInt(3),
              i,
              null,
              ScenarioFileTest.bytes("v" + i),
              List.of(),
              random.nextInt(3)));
    }
    ScenarioHeader header =
        new ScenarioHeader(
            "a,b,c",
            "CreateTime",
            Instant.now(),
            List.of(
                new ScenarioHeader.Topic("a", "CreateTime", java.util.Map.of()),
                new ScenarioHeader.Topic("b", "CreateTime", java.util.Map.of()),
                new ScenarioHeader.Topic("c", "CreateTime", java.util.Map.of())));
    Path output = dir.resolve("topics.krpl");
    try (ExternalSorter sorter = new ExternalSorter(8 * 1024, tmp)) {
      for (ScenarioRecord r : input) {
        sorter.add(r);
      }
      assertThat(sorter.chunkCount()).isGreaterThan(1);
      try (ScenarioWriter writer = new ScenarioWriter(output, header)) {
        sorter.writeTo(writer);
        writer.commit();
      }
    }
    List<ScenarioRecord> sorted = new ArrayList<>(input);
    sorted.sort(ScenarioRecord.REPLAY_ORDER);
    try (ScenarioReader reader = new ScenarioReader(output)) {
      List<ScenarioRecord> read = ScenarioFileTest.readAll(reader);
      assertThat(read).isSortedAccordingTo(ScenarioRecord.REPLAY_ORDER);
      assertThat(read)
          .extracting(ScenarioRecord::offset)
          .containsExactlyElementsOf(sorted.stream().map(ScenarioRecord::offset).toList());
      assertThat(read)
          .extracting(ScenarioRecord::topicIndex)
          .containsExactlyElementsOf(sorted.stream().map(ScenarioRecord::topicIndex).toList());
    }
  }
}
