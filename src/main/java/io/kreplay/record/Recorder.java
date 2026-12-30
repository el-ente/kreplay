package io.kreplay.record;

import io.kreplay.scenario.ExternalSorter;
import io.kreplay.scenario.ScenarioHeader;
import io.kreplay.scenario.ScenarioRecord;
import io.kreplay.scenario.ScenarioWriter;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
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
 * Reads every partition of a topic within a window and writes the records, sorted by timestamp, to
 * a scenario file. No consumer group offsets are committed.
 */
public final class Recorder {
  private static final Logger log = LoggerFactory.getLogger(Recorder.class);
  private static final Duration POLL_TIMEOUT = Duration.ofMillis(500);
  private static final Duration METADATA_TIMEOUT = Duration.ofSeconds(30);
  private static final long PROGRESS_INTERVAL_NANOS = Duration.ofSeconds(10).toNanos();

  private final Properties consumerProperties;
  private final String topic;
  private final StartPosition start;
  private final EndPosition end;
  private final long maxMessages;
  private final long sortMemoryBytes;
  private final Path tempDir;
  private volatile boolean stopRequested;
  private volatile KafkaConsumer<byte[], byte[]> activeConsumer;

  /**
   * @param maxMessages stop after this many records; {@code Long.MAX_VALUE} for no limit
   * @param sortMemoryBytes memory to use for sorting before spilling to {@code tempDir}
   */
  public Recorder(
      Properties consumerProperties,
      String topic,
      StartPosition start,
      EndPosition end,
      long maxMessages,
      long sortMemoryBytes,
      Path tempDir) {
    this.consumerProperties = withDefaults(consumerProperties);
    this.topic = Objects.requireNonNull(topic, "topic");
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
        log.info(
            "Recording {} partitions {} until {}", topic, partitionNumbers(partitions), endInstant);
      } else {
        log.info("Recording {} up to end offsets {}", topic, endOffsets);
      }

      Set<TimestampType> timestampTypes = EnumSet.noneOf(TimestampType.class);
      // Per source partition: first offset, last offset, count. Records of one partition arrive
      // in offset order.
      Map<Integer, long[]> ranges = new java.util.TreeMap<>();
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
          timestampTypes.add(record.timestampType());
          sorter.add(toScenarioRecord(record));
          long[] range =
              ranges.computeIfAbsent(record.partition(), p -> new long[] {record.offset(), 0, 0});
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

      String timestampType = describe(timestampTypes);
      if (timestampType.equals("Mixed")) {
        log.warn("Topic {} has records with different timestamp types: {}", topic, timestampTypes);
      }
      Map<Integer, ScenarioHeader.OffsetRange> recorded = new java.util.TreeMap<>();
      ranges.forEach(
          (partition, r) ->
              recorded.put(partition, new ScenarioHeader.OffsetRange(r[0], r[1], r[2])));
      log.info("Recorded offset ranges by partition: {}", recorded);
      try (ScenarioWriter writer =
          new ScenarioWriter(
              output, new ScenarioHeader(topic, timestampType, Instant.now(), recorded))) {
        sorter.writeTo(writer);
        writer.commit();
        log.info(
            "Wrote {} messages to {} (timestamp type {})", writer.count(), output, timestampType);
        return new Result(output, writer.count(), timestampType, stoppedEarly, recorded);
      }
    }
  }

  private List<TopicPartition> partitionsOf(KafkaConsumer<byte[], byte[]> consumer) {
    List<PartitionInfo> infos = consumer.partitionsFor(topic, METADATA_TIMEOUT);
    if (infos == null || infos.isEmpty()) {
      throw new IllegalStateException("Topic " + topic + " does not exist or has no partitions");
    }
    Set<Integer> existing = new java.util.TreeSet<>();
    for (PartitionInfo info : infos) {
      existing.add(info.partition());
    }
    List<TopicPartition> partitions = new ArrayList<>();
    for (int partition : existing) {
      partitions.add(new TopicPartition(topic, partition));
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

  private static List<Integer> partitionNumbers(List<TopicPartition> partitions) {
    return partitions.stream().map(TopicPartition::partition).toList();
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

  private static ScenarioRecord toScenarioRecord(ConsumerRecord<byte[], byte[]> record) {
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
        headers);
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
   * @param messages records written to the scenario
   * @param timestampType timestamp type of the recorded records
   * @param stoppedEarly whether the recording was interrupted before the end of its window
   * @param partitions the offset range read from each partition
   */
  public record Result(
      Path output,
      long messages,
      String timestampType,
      boolean stoppedEarly,
      Map<Integer, ScenarioHeader.OffsetRange> partitions) {

    public String toJson() {
      StringBuilder ranges = new StringBuilder();
      partitions.forEach(
          (partition, r) -> {
            if (ranges.length() > 0) {
              ranges.append(", ");
            }
            ranges.append(
                String.format(
                    java.util.Locale.ROOT,
                    "{\"partition\": %d, \"firstOffset\": %d, \"lastOffset\": %d,"
                        + " \"messages\": %d}",
                    partition,
                    r.firstOffset(),
                    r.lastOffset(),
                    r.messages()));
          });
      return String.format(
          java.util.Locale.ROOT,
          "{\"output\": %s, \"messages\": %d, \"timestampType\": %s, \"stoppedEarly\": %s,"
              + " \"offsetRanges\": [%s]}%n",
          io.kreplay.util.Json.quote(output.toString()),
          messages,
          io.kreplay.util.Json.quote(timestampType),
          stoppedEarly,
          ranges);
    }
  }
}
