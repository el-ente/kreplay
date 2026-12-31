package io.kreplay.replay;

import static org.assertj.core.api.Assertions.assertThat;

import io.kreplay.scenario.ScenarioHeader;
import io.kreplay.scenario.ScenarioReader;
import io.kreplay.scenario.ScenarioRecord;
import io.kreplay.scenario.ScenarioWriter;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PrefetchingSourceTest {
  @TempDir Path dir;

  @Test
  void keepsBufferedBytesWithinTheBudgetAndDeliversEveryRecordInOrder() throws Exception {
    Path file = dir.resolve("big.krpl");
    int count = 200;
    try (ScenarioWriter writer =
        new ScenarioWriter(file, new ScenarioHeader("t", "CreateTime", Instant.now()))) {
      for (int i = 0; i < count; i++) {
        writer.append(new ScenarioRecord(i, 0, i, null, new byte[100_000], List.of()));
      }
      writer.commit();
    }
    long budget = 1_000_000; // about 10 records
    try (ScenarioReader reader = new ScenarioReader(file);
        PrefetchingSource source = new PrefetchingSource(reader, budget)) {
      source.start();
      source.awaitPrimed();
      Thread.sleep(200);
      assertThat(source.bufferedBytes()).isLessThanOrEqualTo(budget);

      long maxSeen = 0;
      for (int i = 0; i < count; i++) {
        ScenarioRecord record = source.take();
        assertThat(record.offset()).isEqualTo(i);
        maxSeen = Math.max(maxSeen, source.bufferedBytes());
      }
      assertThat(source.take()).isNull();
      assertThat(source.take()).isNull();
      // The budget plus the records released in chunks by the consumer.
      assertThat(maxSeen).isLessThanOrEqualTo(budget + (2L << 20));
    }
  }

  @Test
  void acceptsARecordLargerThanTheBudget() throws Exception {
    Path file = dir.resolve("huge.krpl");
    try (ScenarioWriter writer =
        new ScenarioWriter(file, new ScenarioHeader("t", "CreateTime", Instant.now()))) {
      writer.append(new ScenarioRecord(1, 0, 0, null, new byte[50_000], List.of()));
      writer.append(new ScenarioRecord(2, 0, 1, null, new byte[50_000], List.of()));
      writer.commit();
    }
    try (ScenarioReader reader = new ScenarioReader(file);
        PrefetchingSource source = new PrefetchingSource(reader, 1_000)) {
      source.start();
      source.awaitPrimed();
      assertThat(source.take().offset()).isZero();
      assertThat(source.take().offset()).isEqualTo(1);
      assertThat(source.take()).isNull();
    }
  }
}
