package io.kreplay.scenario;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ScenarioSummaryTest {
  @TempDir Path dir;

  @Test
  void summarizesEachTopic() throws Exception {
    Path file = dir.resolve("multi.krpl");
    ScenarioHeader header =
        new ScenarioHeader(
            "orders,payments,empty",
            "Mixed",
            Instant.ofEpochMilli(1_700_000_000_000L),
            List.of(
                new ScenarioHeader.Topic(
                    "orders", "CreateTime", Map.of(0, new ScenarioHeader.OffsetRange(0, 2, 3))),
                new ScenarioHeader.Topic(
                    "payments",
                    "LogAppendTime",
                    Map.of(1, new ScenarioHeader.OffsetRange(5, 6, 2))),
                new ScenarioHeader.Topic("empty", "Unknown", Map.of())));
    try (ScenarioWriter writer = new ScenarioWriter(file, header)) {
      writer.append(rec(1_000, 0, 0, 0));
      writer.append(rec(1_000, 0, 1, 1));
      writer.append(rec(1_250, 1, 1, 5));
      writer.append(rec(2_000, 0, 0, 2));
      writer.append(rec(2_500, 1, 1, 6));
      writer.commit();
    }

    ScenarioSummary summary = ScenarioSummary.of(file);

    assertThat(summary.version()).isEqualTo(3);
    assertThat(summary.messages()).isEqualTo(5);
    assertThat(summary.peakPerMillisecond()).isEqualTo(2);
    assertThat(summary.topics()).hasSize(3);
    ScenarioSummary.TopicSummary orders = summary.topics().get(0);
    assertThat(orders.messages()).isEqualTo(3);
    assertThat(orders.startOffsetMillis(summary.firstTimestamp())).isZero();
    assertThat(orders.lastTimestamp()).isEqualTo(2_000);
    ScenarioSummary.TopicSummary payments = summary.topics().get(1);
    assertThat(payments.messages()).isEqualTo(2);
    assertThat(payments.partitions()).isEqualTo(2);
    assertThat(payments.startOffsetMillis(summary.firstTimestamp())).isEqualTo(250);
    assertThat(summary.topics().get(2).messages()).isZero();

    String json = summary.toJson();
    assertThat(json)
        .contains("\"formatVersion\": 3")
        .contains(
            "{\"topic\": \"payments\", \"timestampType\": \"LogAppendTime\", \"messages\": 2,")
        .contains("\"startOffsetMillis\": 250")
        .contains(
            "{\"topic\": \"orders\", \"partition\": 0, \"firstOffset\": 0, \"lastOffset\": 2,"
                + " \"messages\": 3}");
    assertThat(summary.toText()).contains("topic payments: 2 messages, LogAppendTime");
  }

  @Test
  void summarizesVersionTwoFilesAsOneTopic() throws Exception {
    Path file = Path.of(getClass().getResource("/scenarios/orders-v2.krpl").toURI());
    ScenarioSummary summary = ScenarioSummary.of(file);
    assertThat(summary.version()).isEqualTo(2);
    assertThat(summary.messages()).isEqualTo(5);
    assertThat(summary.topics())
        .singleElement()
        .satisfies(
            t -> {
              assertThat(t.topic().name()).isEqualTo("orders");
              assertThat(t.messages()).isEqualTo(5);
            });
    assertThat(summary.toJson())
        .contains("\"source\": \"orders\"")
        .contains("\"partitionCount\": 2")
        .contains("{\"topic\": \"orders\", \"partition\": 1, \"firstOffset\": 4");
  }

  private static ScenarioRecord rec(long ts, int topic, int partition, long offset) {
    return new ScenarioRecord(ts, partition, offset, null, new byte[] {1}, List.of(), topic);
  }
}
