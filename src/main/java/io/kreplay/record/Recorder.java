package io.kreplay.record;

import io.kreplay.scenario.ExternalSorter;
import io.kreplay.scenario.ScenarioHeader;
import io.kreplay.scenario.ScenarioRecord;
import io.kreplay.scenario.ScenarioWriter;
import io.kreplay.util.Json;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads every partition of one or more topics within a window and writes the records, sorted by
 * timestamp on a single timeline, to a scenario file. No consumer group offsets are committed.
 */
public final class Recorder {
  private static final Logger log = LoggerFactory.getLogger(Recorder.class);
  private static final Duration POLL_TIMEOUT = Duration.ofMillis(500);
  private static final Duration METADATA_TIMEOUT = Duration.ofSeconds(30);
  private static final long PROGRESS_INTERVAL_NANOS = Duration.ofSeconds(10).toNanos();

  private final Properties consumerProperties;
  private final List<String> topics;
  private final Map<String, Integer> topicIndex = new HashMap<>();
  private final StartPosition start;
  private final EndPosition end;
  private final long maxMessages;
  private final long sortMemoryBytes;
  private final Path tempDir;
  private volatile boolean stopRequested;
  private volatile KafkaConsumer<byte[], byte[]> activeConsumer;

  /** Records a single topic. */
  public Recorder(
      Properties consumerProperties,
      String topic,
      StartPosition start,
      EndPosition end,
      long maxMessages,
      long sortMemoryBytes,
      Path tempDir) {
    this(
        consumerProperties,
        List.of(Objects.requireNonNull(topic, "topic")),
        start,
        end,
        maxMessages,
        sortMemoryBytes,
        tempDir);
  }

  /**
   * @param topics the topics to record, in the order the scenario lists them; at least one, no
   *     duplicates
   * @param maxMessages stop after this many records, across every topic; {@code Long.MAX_VALUE} for
   *     no limit
   * @param sortMemoryBytes memory to use for sorting before spilling to {@code tempDir}
   */
  public Recorder(
      Properties consumerProperties,
      List<String> topics,
      StartPosition start,
      EndPosition end,
      long maxMessages,
      long sortMemoryBytes,
      Path tempDir) {
    this.consumerProperties = withDefaults(consumerProperties);
    this.topics = List.copyOf(topics);
    if (this.topics.isEmpty()) {
      throw new IllegalArgumentException("At least one topic is required");
    }
    for (String topic : this.topics) {
      if (topic.isBlank()) {
        throw new IllegalArgumentException("Topic names must not be empty");
      }
      if (topicIndex.putIfAbsent(topic, topicIndex.size()) != null) {
        throw new IllegalArgumentException("Topic " + topic + " is listed more than once");
      }
    }
    this.start = Objects.requireNonNull(start, "start");
    this.end = Objects.requireNonNull(end, "end");
    if (maxMessages <= 0) {
      throw new IllegalArgumentException("maxMessages must be positive");
    }
    this.maxMessages = maxMessages;
    this.sortMemoryBytes = sortMemoryBytes;
    this.tempDir = Objects.requireNonNull(tempDir, "tempDir");
  }

  static Properties withDefaults(Properties userProperties) {
    Properties props = new Properties();
    props.put(ConsumerConfig.CLIENT_ID_CONFIG, "kreplay-record");
    props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "5000");
    // Never record aborted transactional messages unless asked to.
    props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    props.putAll(userProperties);
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    // Fail instead of silently jumping elsewhere if retention deletes records being read.
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    props.put(
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    return props;
  }

  /**
   * Asks a running recording to stop and write what it has so far. Safe to call from any thread.
   */
  public void requestStop() {
    stopRequested = true;
    KafkaConsumer<byte[], byte[]> consumer = activeConsumer;
    if (consumer != null) {
      consumer.wakeup();
    }
  }

  /** Records into {@code output}, replacing it atomically when done. */
  public Result record(Path output) throws IOException {
    try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(consumerProperties);
        ExternalSorter sorter = new ExternalSorter(sortMemoryBytes, tempDir)) {
      activeConsumer = consumer;
      List<TopicPartition> partitions = partitionsOf(consumer);
      consumer.assign(partitions);
      seekToStart(consumer, partitions);
      Map<TopicPartition, Long> endOffsets = initialEndOffsets(consumer, partitions);
      Instant endInstant = end instanceof EndPosition.At at ? at.instant() : null;
      if (endInstant != null) {
        log.info("Recording partitions {} until {}", partitions, endInstant);
      } else {
        log.info("Recording up to end offsets {}", endOffsets);
      }

      List<Set<TimestampType>> timestampTypes = new ArrayList<>();
      for (int i = 0; i < topics.size(); i++) {
        timestampTypes.add(EnumSet.noneOf(TimestampType.class));
      }
      // Per source partition: first offset, last offset, count. Records of one partition arrive
      // in offset order.
      Map<TopicPartition, long[]> ranges = new HashMap<>();
      long nextProgress = System.nanoTime() + PROGRESS_INTERVAL_NANOS;
      boolean stoppedEarly = false;
      while (true) {
        if (stopRequested) {
          stoppedEarly = true;
          break;
        }
        if (endOffsets == null && Instant.now().isAfter(endInstant)) {
          endOffsets = consumer.endOffsets(partitions);
          log.info("Reached {}; draining up to end offsets {}", endInstant, endOffsets);
        }
        if (endOffsets != null && reachedEnd(consumer, partitions, endOffsets)) {
          break;
        }
        ConsumerRecords<byte[], byte[]> records;
        try {
          records = consumer.poll(POLL_TIMEOUT);
        } catch (WakeupException e) {
          stoppedEarly = true;
          break;
        } catch (OffsetOutOfRangeException e) {
          throw new IllegalStateException(
              "Records were deleted by the topic's retention before they could be read, at "
                  + e.offsetOutOfRangePartitions()
                  + ". Record a later range, for example with a later --from.",
              e);
        }
        for (ConsumerRecord<byte[], byte[]> record : records) {
          if (!inWindow(record, endOffsets, endInstant)) {
            continue;
          }
          int index = topicIndex.get(record.topic());
          timestampTypes.get(index).add(record.timestampType());
          sorter.add(toScenarioRecord(record, index));
          long[] range =
              ranges.computeIfAbsent(
                  new TopicPartition(record.topic(), record.partition()),
                  tp -> new long[] {record.offset(), 0, 0});
          range[1] = record.offset();
          range[2]++;
          if (sorter.size() >= maxMessages) {
            break;
          }
        }
        if (sorter.size() >= maxMessages) {
          log.info("Reached the limit of {} messages", maxMessages);
          break;
        }
        if (System.nanoTime() >= nextProgress) {
          log.info("Recorded {} messages so far", sorter.size());
          nextProgress = System.nanoTime() + PROGRESS_INTERVAL_NANOS;
        }
      }
      activeConsumer = null;
      if (stoppedEarly) {
        log.warn("Recording stopped early; writing the {} messages read so far", sorter.size());
      }

      Set<TimestampType> allTypes = EnumSet.noneOf(TimestampType.class);
      List<ScenarioHeader.Topic> recorded = new ArrayList<>();
      for (int i = 0; i < topics.size(); i++) {
        String topic = topics.get(i);
        Set<TimestampType> types = timestampTypes.get(i);
        allTypes.addAll(types);
        if (types.size() > 1) {
          log.warn("Topic {} has records with different timestamp types: {}", topic, types);
        }
        Map<Integer, ScenarioHeader.OffsetRange> offsets = new TreeMap<>();
        ranges.forEach(
            (tp, r) -> {
              if (tp.topic().equals(topic)) {
                offsets.put(tp.partition(), new ScenarioHeader.OffsetRange(r[0], r[1], r[2]));
              }
            });
        log.info("Recorded offset ranges of {} by partition: {}", topic, offsets);
        recorded.add(new ScenarioHeader.Topic(topic, describe(types), offsets));
      }
      String timestampType = describe(allTypes);
      if (timestampType.equals("Mixed")) {
        log.warn(
            "The recorded records have different timestamp types: {}. Their timelines may not be"
                + " comparable.",
            allTypes);
      }
      try (ScenarioWriter writer =
          new ScenarioWriter(
              output,
              new ScenarioHeader(
                  String.join(",", topics), timestampType, Instant.now(), recorded))) {
        sorter.writeTo(writer);
        writer.commit();
        log.info(
            "Wrote {} messages to {} (timestamp type {})", writer.count(), output, timestampType);
        return new Result(output, writer.count(), timestampType, stoppedEarly, recorded);
      }
    }
  }

  private List<TopicPartition> partitionsOf(KafkaConsumer<byte[], byte[]> consumer) {
    List<TopicPartition> partitions = new ArrayList<>();
    for (String topic : topics) {
      List<PartitionInfo> infos = consumer.partitionsFor(topic, METADATA_TIMEOUT);
      if (infos == null || infos.isEmpty()) {
        throw new IllegalStateException("Topic " + topic + " does not exist or has no partitions");
      }
      Set<Integer> existing = new java.util.TreeSet<>();
      for (PartitionInfo info : infos) {
        existing.add(info.partition());
      }
      for (int partition : existing) {
        partitions.add(new TopicPartition(topic, partition));
      }
    }
    return partitions;
  }

  private Map<TopicPartition, Long> initialEndOffsets(
      KafkaConsumer<byte[], byte[]> consumer, List<TopicPartition> partitions) {
    return end instanceof EndPosition.Now ? consumer.endOffsets(partitions) : null;
  }

  private void seekToStart(
      KafkaConsumer<byte[], byte[]> consumer, List<TopicPartition> partitions) {
    switch (start) {
      case StartPosition.Earliest e -> consumer.seekToBeginning(partitions);
      case StartPosition.Latest l -> consumer.seekToEnd(partitions);
      case StartPosition.At at -> {
        Map<TopicPartition, Long> query = new HashMap<>();
        for (TopicPartition tp : partitions) {
          query.put(tp, at.instant().toEpochMilli());
        }
        Map<TopicPartition, OffsetAndTimestamp> found = consumer.offsetsForTimes(query);
        List<TopicPartition> noneAfter = new ArrayList<>();
        for (TopicPartition tp : partitions) {
          OffsetAndTimestamp offset = found.get(tp);
          if (offset == null) {
            noneAfter.add(tp);
          } else {
            consumer.seek(tp, offset.offset());
          }
        }
        if (!noneAfter.isEmpty()) {
          consumer.seekToEnd(noneAfter);
        }
      }
    }
  }

  private static boolean reachedEnd(
      KafkaConsumer<byte[], byte[]> consumer,
      List<TopicPartition> partitions,
      Map<TopicPartition, Long> endOffsets) {
    for (TopicPartition tp : partitions) {
      if (consumer.position(tp) < endOffsets.get(tp)) {
        return false;
      }
    }
    return true;
  }

  private static boolean inWindow(
      ConsumerRecord<byte[], byte[]> record,
      Map<TopicPartition, Long> endOffsets,
      Instant endInstant) {
    if (endOffsets != null) {
      Long endOffset = endOffsets.get(new TopicPartition(record.topic(), record.partition()));
      if (endOffset != null && record.offset() >= endOffset) {
        return false;
      }
    }
    return endInstant == null || record.timestamp() < endInstant.toEpochMilli();
  }

  private static ScenarioRecord toScenarioRecord(
      ConsumerRecord<byte[], byte[]> record, int topicIndex) {
    List<ScenarioRecord.Header> headers = new ArrayList<>();
    for (Header header : record.headers()) {
      headers.add(new ScenarioRecord.Header(header.key(), header.value()));
    }
    return new ScenarioRecord(
        record.timestamp(),
        record.partition(),
        record.offset(),
        record.key(),
        record.value(),
        headers,
        topicIndex);
  }

  static String describe(Set<TimestampType> types) {
    if (types.isEmpty()) {
      return "Unknown";
    }
    if (types.size() > 1) {
      return "Mixed";
    }
    return switch (types.iterator().next()) {
      case CREATE_TIME -> "CreateTime";
      case LOG_APPEND_TIME -> "LogAppendTime";
      case NO_TIMESTAMP_TYPE -> "Unknown";
    };
  }

  /**
   * Outcome of a recording.
   *
   * @param output the scenario file written
   * @param messages records written to the scenario, across every topic
   * @param timestampType timestamp type of the recorded records, across every topic
   * @param stoppedEarly whether the recording was interrupted before the end of its window
   * @param topics each recorded topic with its timestamp type and the offset range read from each
   *     partition
   */
  public record Result(
      Path output,
      long messages,
      String timestampType,
      boolean stoppedEarly,
      List<ScenarioHeader.Topic> topics) {

    public Result {
      topics = List.copyOf(topics);
    }

    public String toJson() {
      List<String> ranges = new ArrayList<>();
      List<String> topicJson = new ArrayList<>();
      for (ScenarioHeader.Topic topic : topics) {
        long count = 0;
        for (var entry : topic.partitions().entrySet()) {
          ScenarioHeader.OffsetRange r = entry.getValue();
          count += r.messages();
          ranges.add(
              String.format(
                  Locale.ROOT,
                  "{\"topic\": %s, \"partition\": %d, \"firstOffset\": %d,"
                      + " \"lastOffset\": %d, \"messages\": %d}",
                  Json.quote(topic.name()),
                  entry.getKey(),
                  r.firstOffset(),
                  r.lastOffset(),
                  r.messages()));
        }
        topicJson.add(
            String.format(
                Locale.ROOT,
                "{\"topic\": %s, \"messages\": %d, \"timestampType\": %s}",
                Json.quote(topic.name()),
                count,
                Json.quote(topic.timestampType())));
      }
      return String.format(
          Locale.ROOT,
          "{\"output\": %s, \"messages\": %d, \"timestampType\": %s, \"stoppedEarly\": %s,"
              + " \"topics\": [%s], \"offsetRanges\": [%s]}%n",
          Json.quote(output.toString()),
          messages,
          Json.quote(timestampType),
          stoppedEarly,
          String.join(", ", topicJson),
          String.join(", ", ranges));
    }
  }
}
