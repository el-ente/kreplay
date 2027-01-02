package io.kreplay;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import io.kreplay.cadence.CadenceAnalyzer;
import io.kreplay.cadence.CadenceReport;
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
      assertThat(reader.header().topics().get(0).partitions())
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

  @Test
  void recordsSeveralTopicsOnOneTimelineAndReplaysThemInStep() throws Exception {
    String orders = topic(2);
    String payments = topic(1);
    long base = Instant.now().minusSeconds(60).toEpochMilli();
    int perTopic = 50;
    // Interleaved timestamps: orders every 20 ms from 0, payments every 20 ms from 7 ms. Payments
    // are produced first, so only sorting across topics puts them in the right place.
    List<ProducerRecord<byte[], byte[]>> produced = new ArrayList<>();
    for (int i = 0; i < perTopic; i++) {
      ProducerRecord<byte[], byte[]> p =
          new ProducerRecord<>(payments, 0, base + i * 20L + 7, bytes("p" + i), bytes("pay-" + i));
      p.headers().add("origin", bytes("payments-" + i));
      produced.add(p);
    }
    for (int i = 0; i < perTopic; i++) {
      produced.add(
          new ProducerRecord<>(orders, i % 2, base + i * 20L, bytes("o" + i), bytes("ord-" + i)));
    }
    produce(produced);

    Path scenario = dir.resolve("flow.krpl.gz");
    Recorder.Result result =
        new Recorder(
                clientProps(),
                List.of(orders, payments),
                new StartPosition.Earliest(),
                new EndPosition.Now(),
                Long.MAX_VALUE,
                1 << 11, // tiny sort buffer to exercise spilling across topics
                dir)
            .record(scenario);

    assertThat(result.messages()).isEqualTo(2L * perTopic);
    assertThat(result.topics()).extracting(t -> t.name()).containsExactly(orders, payments);
    assertThat(result.topics().get(0).partitions()).containsOnlyKeys(0, 1);
    assertThat(result.topics().get(1).partitions())
        .containsExactly(
            Map.entry(0, new io.kreplay.scenario.ScenarioHeader.OffsetRange(0, 49, 50)));
    assertThat(result.toJson()).contains("{\"topic\": \"" + payments + "\", \"messages\": 50,");
    try (ScenarioReader reader = new ScenarioReader(scenario)) {
      assertThat(reader.header().topicNames()).containsExactly(orders, payments);
      assertThat(reader.header().source()).isEqualTo(orders + "," + payments);
    }
    List<ScenarioRecord> recorded = readAll(scenario);
    assertThat(recorded).isSortedAccordingTo(ScenarioRecord.REPLAY_ORDER);
    List<String> expectedOrder = new ArrayList<>();
    for (int i = 0; i < perTopic; i++) {
      expectedOrder.add("ord-" + i);
      expectedOrder.add("pay-" + i);
    }
    assertThat(recorded)
        .extracting(r -> string(r.value()))
        .containsExactlyElementsOf(expectedOrder);
    assertThat(recorded)
        .allSatisfy(
            r -> assertThat(r.topicIndex()).isEqualTo(string(r.value()).startsWith("ord") ? 0 : 1));

    String ordersTarget = logAppendTimeTopic(2);
    String paymentsTarget = logAppendTimeTopic(1);
    ReplayReport report;
    try (KafkaRecordSender sender =
        new KafkaRecordSender(
            clientProps(),
            List.of(ordersTarget, paymentsTarget),
            KafkaRecordSender.Partitioning.ORIGINAL,
            KafkaRecordSender.TimestampMode.REPLAY,
            true,
            "multi-run",
            topic(1),
            200)) {
      report =
          new Replayer(
                  new ReplayOptions(
                      1.0, false, 200_000, Duration.ofMillis(200), 1L << 20, Duration.ZERO))
              .replay(scenario, sender);
    }
    assertThat(report.messages()).isEqualTo(2L * perTopic);
    assertThat(report.failures()).isZero();
    assertThat(report.topics())
        .extracting(t -> t.source() + ">" + t.target() + ":" + t.messages() + "/" + t.failures())
        .containsExactly(
            orders + ">" + ordersTarget + ":50/0", payments + ">" + paymentsTarget + ":50/0");

    List<ConsumerRecord<byte[], byte[]>> replayedOrders = consumeAll(ordersTarget, perTopic);
    List<ConsumerRecord<byte[], byte[]>> replayedPayments = consumeAll(paymentsTarget, perTopic);
    assertThat(replayedOrders)
        .hasSize(perTopic)
        .allSatisfy(r -> assertThat(string(r.value())).startsWith("ord-"));
    assertThat(replayedPayments)
        .hasSize(perTopic)
        .allSatisfy(
            r -> {
              assertThat(string(r.value())).startsWith("pay-");
              assertThat(string(r.headers().lastHeader("origin").value()))
                  .isEqualTo("payments-" + string(r.value()).substring(4));
            });

    Map<String, Long> scheduled = new HashMap<>();
    Map<String, Long> sent = new HashMap<>();
    for (ConsumerRecord<byte[], byte[]> r : concat(replayedOrders, replayedPayments)) {
      scheduled.put(string(r.value()), micros(r, KafkaRecordSender.SCHEDULED_TIME_HEADER));
      sent.put(string(r.value()), micros(r, KafkaRecordSender.SEND_TIME_HEADER));
    }
    // One timeline: every message was scheduled exactly at its original offset from the first
    // message of the scenario, whichever topic it belongs to.
    long origin = scheduled.get("ord-0");
    for (int i = 0; i < perTopic; i++) {
      assertThat(scheduled.get("ord-" + i) - origin).isCloseTo(i * 20_000L, within(2L));
      assertThat(scheduled.get("pay-" + i) - origin).isCloseTo(i * 20_000L + 7_000, within(2L));
    }
    // And they went out in that order, with the gaps between topics kept. Loose bounds: CI
    // machines are noisy; the benchmark measures precision.
    List<String> bySendTime = new ArrayList<>(sent.keySet());
    bySendTime.sort(java.util.Comparator.comparing(sent::get));
    assertThat(bySendTime).containsExactlyElementsOf(expectedOrder);
    List<Long> crossTopicGaps = new ArrayList<>();
    for (int i = 0; i < perTopic; i++) {
      crossTopicGaps.add(sent.get("pay-" + i) - sent.get("ord-" + i));
    }
    crossTopicGaps.sort(null);
    assertThat(crossTopicGaps.get(perTopic / 2)).isBetween(6_000L, 8_000L);
    assertThat(crossTopicGaps).allSatisfy(gap -> assertThat(gap).isBetween(0L, 20_000L));

    CadenceReport cadence =
        new CadenceAnalyzer(clientProps(), List.of(ordersTarget, paymentsTarget), "multi-run")
            .analyze();
    assertThat(cadence.result().messages()).isEqualTo(2L * perTopic);
    assertThat(cadence.arrivalClock()).isEqualTo("LogAppendTime");
    assertThat(cadence.topics())
        .extracting(t -> t.topic() + ":" + t.result().messages() + ":" + t.arrivalClock())
        .containsExactly(ordersTarget + ":50:LogAppendTime", paymentsTarget + ":50:LogAppendTime");
    assertThat(cadence.topicSkewMicros()).isBetween(0L, 50_000L);
    assertThat(cadence.toJson()).contains("\"topicSkewMicros\": ").contains(paymentsTarget);
  }

  @Test
  void cliRecordsInspectsAndReplaysSeveralTopics() throws Exception {
    String orders = topic(1);
    String payments = topic(1);
    long base = Instant.now().minusSeconds(30).toEpochMilli();
    List<ProducerRecord<byte[], byte[]>> produced = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      produced.add(new ProducerRecord<>(orders, 0, base + i * 5L, null, bytes("o" + i)));
      produced.add(new ProducerRecord<>(payments, 0, base + i * 5L + 2, null, bytes("p" + i)));
    }
    produce(produced);
    Path scenario = dir.resolve("cli-flow.krpl");
    String bootstrap = KAFKA.getBootstrapServers();

    assertThat(
            Main.run(
                "record",
                "-b",
                bootstrap,
                "-t",
                orders + "," + payments,
                "-o",
                scenario.toString()))
        .isZero();
    assertThat(io.kreplay.scenario.ScenarioSummary.of(scenario).topics())
        .extracting(t -> t.topic().name() + ":" + t.messages())
        .containsExactly(orders + ":20", payments + ":20");

    // A single --topic is ambiguous for this file, and so is a map that leaves a topic out.
    assertThat(Main.run("replay", "-b", bootstrap, "-i", scenario.toString(), "-t", topic(1)))
        .isEqualTo(io.kreplay.cli.ExitCodes.USAGE);
    assertThat(
            Main.run(
                "replay", "-b", bootstrap, "-i", scenario.toString(), "--topic-map", orders + "=x"))
        .isEqualTo(io.kreplay.cli.ExitCodes.USAGE);

    String ordersTarget = topic(1);
    String paymentsTarget = topic(1);
    Path report = dir.resolve("multi-report.json");
    assertThat(
            Main.run(
                "replay",
                "-b",
                bootstrap,
                "-i",
                scenario.toString(),
                "--topic-map",
                orders + "=" + ordersTarget + "," + payments + "=" + paymentsTarget,
                "--warm-up",
                "100ms",
                "--report",
                report.toString()))
        .isZero();
    assertThat(consumeAll(ordersTarget, 20))
        .hasSize(20)
        .allSatisfy(r -> assertThat(string(r.value())).startsWith("o"));
    assertThat(consumeAll(paymentsTarget, 20))
        .hasSize(20)
        .allSatisfy(r -> assertThat(string(r.value())).startsWith("p"));
    assertThat(java.nio.file.Files.readString(report))
        .contains("\"messages\": 40")
        .contains("\"target\": \"" + paymentsTarget + "\", \"messages\": 20, \"failures\": 0");
  }

  /** The fixture was written by the previous scenario format (version 2) before this change. */
  @Test
  void replaysScenarioFilesFromThePreviousFormat() throws Exception {
    Path fixture = Path.of("src", "test", "resources", "scenarios", "orders-v2.krpl");
    String target = topic(2);
    assertThat(
            Main.run(
                "replay",
                "-b",
                KAFKA.getBootstrapServers(),
                "-i",
                fixture.toString(),
                "-t",
                target,
                "--partitioning",
                "ORIGINAL",
                "--warm-up",
                "0s"))
        .isZero();
    List<ConsumerRecord<byte[], byte[]>> replayed = consumeAll(target, 5);
    assertThat(replayed)
        .extracting(r -> string(r.value()))
        .containsExactlyInAnyOrder("value-0", "value-1", "value-2", "value-3", "value-4");
    assertThat(replayed)
        .allSatisfy(
            r ->
                assertThat(string(r.headers().lastHeader("origin").value()))
                    .isEqualTo("o" + string(r.value()).substring(6)));
    assertThat(replayed.stream().filter(r -> r.partition() == 1)).hasSize(2);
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

  private static String logAppendTimeTopic(int partitions) throws Exception {
    String name = "t-" + UUID.randomUUID();
    admin
        .createTopics(
            List.of(
                new NewTopic(name, partitions, (short) 1)
                    .configs(Map.of("message.timestamp.type", "LogAppendTime"))))
        .all()
        .get();
    return name;
  }

  private static long micros(ConsumerRecord<byte[], byte[]> record, String header) {
    return ByteBuffer.wrap(record.headers().lastHeader(header).value()).getLong();
  }

  private static <T> List<T> concat(List<T> a, List<T> b) {
    List<T> out = new ArrayList<>(a);
    out.addAll(b);
    return out;
  }

  private static String string(byte[] bytes) {
    return new String(bytes, StandardCharsets.UTF_8);
  }

  private static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }
}
