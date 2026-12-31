package io.kreplay;

import static org.assertj.core.api.Assertions.assertThat;

import io.kreplay.kafka.KafkaRecordSender;
import io.kreplay.record.EndPosition;
import io.kreplay.record.Recorder;
import io.kreplay.record.StartPosition;
import io.kreplay.replay.ReplayOptions;
import io.kreplay.replay.ReplayReport;
import io.kreplay.replay.Replayer;
import io.kreplay.scenario.ScenarioReader;
import io.kreplay.scenario.ScenarioRecord;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

@Testcontainers
class RecordReplayIT {
  @Container static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");

  static Admin admin;

  @TempDir Path dir;

  @BeforeAll
  static void setUp() {
    admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()));
  }

  @Test
  void recordsAllPartitionsSortedAndReplaysThemFaithfully() throws Exception {
    String source = topic(3);
    String target = topic(3);
    long base = Instant.now().minusSeconds(60).toEpochMilli();
    // Timestamps interleave across partitions, so sorting is required.
    List<ProducerRecord<byte[], byte[]>> produced = new ArrayList<>();
    for (int i = 0; i < 300; i++) {
      int partition = i % 3;
      long ts = base + (i / 3) * 4L + (2 - partition);
      byte[] key = i % 10 == 0 ? null : bytes("key-" + (i % 7));
      ProducerRecord<byte[], byte[]> record =
          new ProducerRecord<>(source, partition, ts, key, bytes("value-" + i));
      record.headers().add("origin", bytes("test-" + i));
      produced.add(record);
    }
    produce(produced);

    Path scenario = dir.resolve("scenario.krpl.gz");
    Recorder.Result result =
        new Recorder(
                clientProps(),
                source,
                new StartPosition.Earliest(),
                new EndPosition.Now(),
                Long.MAX_VALUE,
                1 << 12, // tiny sort buffer to exercise spilling
                dir)
            .record(scenario);

    assertThat(result.messages()).isEqualTo(300);
    assertThat(result.timestampType()).isEqualTo("CreateTime");
    try (ScenarioReader reader = new ScenarioReader(scenario)) {
      assertThat(reader.header().partitions())
          .containsOnlyKeys(0, 1, 2)
          .allSatisfy(
              (partition, range) -> {
                assertThat(range.firstOffset()).isZero();
                assertThat(range.lastOffset()).isEqualTo(99);
                assertThat(range.messages()).isEqualTo(100);
              });
    }
    List<ScenarioRecord> recorded = readAll(scenario);
    assertThat(recorded).isSortedAccordingTo(ScenarioRecord.REPLAY_ORDER);
    assertThat(recorded.get(0).timestamp()).isEqualTo(base);
    ScenarioRecord sample =
        recorded.stream()
            .filter(r -> new String(r.value(), StandardCharsets.UTF_8).equals("value-11"))
            .findFirst()
            .orElseThrow();
    assertThat(sample.key()).isEqualTo(bytes("key-4"));
    assertThat(sample.headers().get(0).value()).isEqualTo(bytes("test-11"));

    ReplayReport report;
    try (KafkaRecordSender sender =
        new KafkaRecordSender(
            clientProps(),
            target,
            KafkaRecordSender.Partitioning.ORIGINAL,
            KafkaRecordSender.TimestampMode.ORIGINAL,
            true,
            "it-run",
            topic(1),
            100)) {
      report =
          new Replayer(
                  new ReplayOptions(
                      4.0, false, 200_000, Duration.ofMillis(100), 1L << 20, Duration.ZERO))
              .replay(scenario, sender);
    }
    assertThat(report.messages()).isEqualTo(300);
    assertThat(report.failures()).isZero();

    List<ConsumerRecord<byte[], byte[]>> replayed = consumeAll(target, 300);
    Map<Integer, List<Long>> timestampsByPartition = new HashMap<>();
    for (ConsumerRecord<byte[], byte[]> r : replayed) {
      timestampsByPartition
          .computeIfAbsent(r.partition(), p -> new ArrayList<>())
          .add(r.timestamp());
      Header sendTime = r.headers().lastHeader(KafkaRecordSender.SEND_TIME_HEADER);
      assertThat(sendTime).isNotNull();
      assertThat(ByteBuffer.wrap(sendTime.value()).getLong())
          .isCloseTo(
              Instant.now().toEpochMilli() * 1_000,
              org.assertj.core.data.Offset.offset(120_000_000L));
      assertThat(r.headers().lastHeader("origin")).isNotNull();
    }
    // Same partition, original timestamps, original order within each partition.
    for (int p = 0; p < 3; p++) {
      assertThat(timestampsByPartition.get(p)).hasSize(100).isSorted();
    }
  }

  @Test
  void capturesLiveTrafficUntilAnInstant() throws Exception {
    String source = topic(2);
    Path scenario = dir.resolve("live.krpl");
    Recorder recorder =
        new Recorder(
            clientProps(),
            source,
            new StartPosition.Latest(),
            new EndPosition.At(Instant.now().plusSeconds(4)),
            Long.MAX_VALUE,
            1 << 20,
            dir);
    CompletableFuture<Recorder.Result> running =
        CompletableFuture.supplyAsync(
            () -> {
              try {
                return recorder.record(scenario);
              } catch (Exception e) {
                throw new RuntimeException(e);
              }
            });
    Thread.sleep(1_500);
    List<ProducerRecord<byte[], byte[]>> live = new ArrayList<>();
    for (int i = 0; i < 50; i++) {
      live.add(new ProducerRecord<>(source, bytes("k" + i), bytes("v" + i)));
    }
    produce(live);

    Recorder.Result result = running.get();
    assertThat(result.messages()).isEqualTo(50);
    assertThat(readAll(scenario)).hasSize(50);
  }

  @Test
  void cliGeneratesAndReplays() throws Exception {
    String target = topic(2);
    Path scenario = dir.resolve("synthetic.krpl");
    Path report = dir.resolve("report.json");
    assertThat(
            Main.run("generate", "-o", scenario.toString(), "--rate", "2000", "--duration", "1s"))
        .isZero();
    assertThat(
            Main.run(
                "replay",
                "-b",
                KAFKA.getBootstrapServers(),
                "-i",
                scenario.toString(),
                "-t",
                target,
                "--warm-up",
                "100ms",
                "--report",
                report.toString()))
        .isZero();
    assertThat(consumeAll(target, 2_000)).hasSize(2_000);
    assertThat(java.nio.file.Files.readString(report)).contains("\"messages\": 2000");
  }

  @Test
  void measuresArrivalCadence() throws Exception {
    String target = "cadence-" + UUID.randomUUID();
    admin
        .createTopics(
            List.of(
                new NewTopic(target, 2, (short) 1)
                    .configs(Map.of("message.timestamp.type", "LogAppendTime"))))
        .all()
        .get();
    Path scenario = dir.resolve("cadence.krpl");
    io.kreplay.generate.SyntheticScenario.generate(
        new io.kreplay.generate.SyntheticScenario.Options(
            500, Duration.ofSeconds(2), 0, Duration.ZERO, Duration.ZERO, 32, 10, 1, 3),
        scenario);
    ReplayReport report;
    try (KafkaRecordSender sender =
        new KafkaRecordSender(
            clientProps(),
            target,
            KafkaRecordSender.Partitioning.KEY,
            KafkaRecordSender.TimestampMode.REPLAY,
            true,
            "cadence-run",
            null,
            0)) {
      report =
          new Replayer(
                  new ReplayOptions(
                      1.0, false, 200_000, Duration.ofMillis(100), 1L << 20, Duration.ZERO))
              .replay(scenario, sender);
    }
    assertThat(report.runId()).isEqualTo("cadence-run");
    assertThat(report.ack().count()).isEqualTo(1_000);

    io.kreplay.cadence.CadenceReport cadence =
        new io.kreplay.cadence.CadenceAnalyzer(clientProps(), target, "cadence-run").analyze();
    assertThat(cadence.arrivalClock()).isEqualTo("LogAppendTime");
    assertThat(cadence.result().messages()).isEqualTo(1_000);
    // Loose bounds: CI machines are noisy; the benchmark measures the real numbers.
    assertThat(cadence.result().medianDelayMicros()).isBetween(-1_000L, 200_000L);
    assertThat(cadence.result().jitter().p50Micros()).isLessThan(20_000);
    assertThat(cadence.toJson()).contains("\"kind\": \"cadence\"");

    assertThat(
            new io.kreplay.cadence.CadenceAnalyzer(clientProps(), target, "another-run")
                .analyze()
                .result()
                .messages())
        .isZero();
  }

  private static Properties clientProps() {
    Properties props = new Properties();
    props.put("bootstrap.servers", KAFKA.getBootstrapServers());
    return props;
  }

  private static String topic(int partitions) throws Exception {
    String name = "t-" + UUID.randomUUID();
    admin.createTopics(List.of(new NewTopic(name, partitions, (short) 1))).all().get();
    return name;
  }

  private static void produce(List<ProducerRecord<byte[], byte[]>> records) {
    Properties props = clientProps();
    try (KafkaProducer<byte[], byte[]> producer =
        new KafkaProducer<>(props, new ByteArraySerializer(), new ByteArraySerializer())) {
      records.forEach(producer::send);
      producer.flush();
    }
  }

  private static List<ConsumerRecord<byte[], byte[]>> consumeAll(String topic, int expected) {
    List<ConsumerRecord<byte[], byte[]>> out = new ArrayList<>();
    try (KafkaConsumer<byte[], byte[]> consumer =
        new KafkaConsumer<>(
            clientProps(), new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
      List<TopicPartition> partitions =
          consumer.partitionsFor(topic).stream()
              .map(p -> new TopicPartition(topic, p.partition()))
              .toList();
      consumer.assign(partitions);
      consumer.seekToBeginning(partitions);
      long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
      while (out.size() < expected && System.nanoTime() < deadline) {
        consumer.poll(Duration.ofMillis(200)).forEach(out::add);
      }
    }
    return out;
  }

  private static List<ScenarioRecord> readAll(Path file) throws Exception {
    List<ScenarioRecord> out = new ArrayList<>();
    try (ScenarioReader reader = new ScenarioReader(file)) {
      ScenarioRecord r;
      while ((r = reader.next()) != null) {
        out.add(r);
      }
    }
    return out;
  }

  private static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }
}
