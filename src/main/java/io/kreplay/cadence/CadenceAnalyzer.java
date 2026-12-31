package io.kreplay.cadence;

import io.kreplay.kafka.KafkaRecordSender;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads a topic that kreplay replayed into and measures how faithfully the records arrived on their
 * schedule, using the scheduled-time header and the broker's append time.
 *
 * <p>The topic must use {@code message.timestamp.type=LogAppendTime} for the record timestamp to be
 * the broker's arrival time. With {@code CreateTime} the timestamp is set by the producer when the
 * record is sent, so the result only reflects the producer side; the report says which. Broker
 * timestamps have millisecond resolution, so single values are only accurate to about ±0.5 ms;
 * arrival times are taken at the middle of their millisecond.
 */
public final class CadenceAnalyzer {
  private static final Logger log = LoggerFactory.getLogger(CadenceAnalyzer.class);
  private static final Duration POLL_TIMEOUT = Duration.ofMillis(500);
  private static final Duration METADATA_TIMEOUT = Duration.ofSeconds(30);

  private final Properties consumerProperties;
  private final String topic;
  private final String runId;

  /**
   * @param runId only count records from this replay run; {@code null} counts every replayed record
   */
  public CadenceAnalyzer(Properties consumerProperties, String topic, String runId) {
    Properties props = new Properties();
    props.put(ConsumerConfig.CLIENT_ID_CONFIG, "kreplay-cadence");
    props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "5000");
    props.putAll(consumerProperties);
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    props.put(
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    this.consumerProperties = props;
    this.topic = Objects.requireNonNull(topic, "topic");
    this.runId = runId;
  }

  /** Reads the topic from its beginning up to its current end and returns the report. */
  public CadenceReport analyze() {
    byte[] wantedRun = runId == null ? null : runId.getBytes(StandardCharsets.UTF_8);
    CadenceStats stats = new CadenceStats();
    Set<TimestampType> types = EnumSet.noneOf(TimestampType.class);
    long skipped = 0;
    try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(consumerProperties)) {
      List<PartitionInfo> infos = consumer.partitionsFor(topic, METADATA_TIMEOUT);
      if (infos == null || infos.isEmpty()) {
        throw new IllegalStateException("Topic " + topic + " does not exist or has no partitions");
      }
      List<TopicPartition> partitions = new ArrayList<>();
      for (PartitionInfo info : infos) {
        partitions.add(new TopicPartition(topic, info.partition()));
      }
      consumer.assign(partitions);
      consumer.seekToBeginning(partitions);
      Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
      log.info("Reading {} up to end offsets {}", topic, end);
      while (!reachedEnd(consumer, partitions, end)) {
        for (ConsumerRecord<byte[], byte[]> record : consumer.poll(POLL_TIMEOUT)) {
          Header scheduled = record.headers().lastHeader(KafkaRecordSender.SCHEDULED_TIME_HEADER);
          Header run = record.headers().lastHeader(KafkaRecordSender.RUN_HEADER);
          if (scheduled == null
              || scheduled.value() == null
              || scheduled.value().length != Long.BYTES
              || (wantedRun != null && (run == null || !Arrays.equals(run.value(), wantedRun)))) {
            skipped++;
            continue;
          }
          types.add(record.timestampType());
          long scheduledMicros = ByteBuffer.wrap(scheduled.value()).getLong();
          stats.add(record.partition(), scheduledMicros, record.timestamp() * 1_000 + 500);
        }
      }
    }
    if (skipped > 0) {
      log.info("Skipped {} records without kreplay timing headers or from other runs", skipped);
    }
    String clock = describe(types);
    if (!clock.equals("LogAppendTime")) {
      log.warn(
          "Topic {} uses {} timestamps, so arrival times are the producer's send times, not the"
              + " broker's. Create it with message.timestamp.type=LogAppendTime to measure arrival.",
          topic,
          clock);
    }
    return new CadenceReport(topic, runId, clock, skipped, stats.compute());
  }

  private static boolean reachedEnd(
      KafkaConsumer<byte[], byte[]> consumer,
      List<TopicPartition> partitions,
      Map<TopicPartition, Long> end) {
    for (TopicPartition tp : partitions) {
      if (consumer.position(tp) < end.get(tp)) {
        return false;
      }
    }
    return true;
  }

  private static String describe(Set<TimestampType> types) {
    if (types.isEmpty()) {
      return "Unknown";
    }
    if (types.size() > 1) {
      return "Mixed";
    }
    return switch (types.iterator().next()) {
      case LOG_APPEND_TIME -> "LogAppendTime";
      case CREATE_TIME -> "CreateTime";
      case NO_TIMESTAMP_TYPE -> "Unknown";
    };
  }
}
