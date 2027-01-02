package io.kreplay.scenario;

import io.kreplay.util.Json;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Statistics about a scenario file, useful to understand the cadence before replaying it.
 *
 * @param header the file header
 * @param version the file format version
 * @param messages number of records
 * @param firstTimestamp timestamp of the first record, epoch ms
 * @param lastTimestamp timestamp of the last record, epoch ms
 * @param partitions highest source partition number plus one, across every topic
 * @param peakPerSecond highest number of records within one calendar second
 * @param peakPerMillisecond highest number of records sharing one millisecond
 * @param bytes total key and value bytes
 * @param topics statistics of each source topic, in header order
 */
public record ScenarioSummary(
    ScenarioHeader header,
    int version,
    long messages,
    long firstTimestamp,
    long lastTimestamp,
    int partitions,
    long peakPerSecond,
    long peakPerMillisecond,
    long bytes,
    List<TopicSummary> topics) {

  public ScenarioSummary {
    topics = List.copyOf(topics);
  }

  /**
   * Statistics of one source topic within the scenario.
   *
   * @param topic the topic as the header describes it
   * @param messages records of this topic
   * @param bytes key and value bytes of this topic
   * @param firstTimestamp timestamp of the topic's first record, epoch ms, or 0 without records
   * @param lastTimestamp timestamp of the topic's last record, epoch ms, or 0 without records
   * @param partitions highest partition number of this topic plus one
   * @param peakPerSecond highest number of this topic's records within one calendar second
   */
  public record TopicSummary(
      ScenarioHeader.Topic topic,
      long messages,
      long bytes,
      long firstTimestamp,
      long lastTimestamp,
      int partitions,
      long peakPerSecond) {

    /**
     * Milliseconds from the scenario's first record to this topic's first record: where this topic
     * starts on the shared timeline.
     */
    public long startOffsetMillis(long scenarioFirstTimestamp) {
      return messages == 0 ? 0 : firstTimestamp - scenarioFirstTimestamp;
    }

    public double averagePerSecond() {
      return rate(messages, firstTimestamp, lastTimestamp);
    }
  }

  private static final class TopicCounter {
    long messages;
    long bytes;
    long first;
    long last;
    int maxPartition = -1;
    long currentSecond = Long.MIN_VALUE;
    long inSecond;
    long peakSecond;

    void add(ScenarioRecord record, long size) {
      long ts = record.timestamp();
      if (messages == 0) {
        first = ts;
      }
      last = ts;
      messages++;
      bytes += size;
      maxPartition = Math.max(maxPartition, record.partition());
      long second = Math.floorDiv(ts, 1000);
      inSecond = second == currentSecond ? inSecond + 1 : 1;
      currentSecond = second;
      peakSecond = Math.max(peakSecond, inSecond);
    }
  }

  /** Reads the whole file and computes its statistics. */
  public static ScenarioSummary of(Path path) throws IOException {
    try (ScenarioReader reader = new ScenarioReader(path)) {
      List<ScenarioHeader.Topic> headerTopics = reader.header().topics();
      TopicCounter[] perTopic = new TopicCounter[headerTopics.size()];
      for (int i = 0; i < perTopic.length; i++) {
        perTopic[i] = new TopicCounter();
      }
      TopicCounter all = new TopicCounter();
      long currentMilli = Long.MIN_VALUE;
      long inMilli = 0;
      long peakMilli = 0;
      ScenarioRecord record;
      while ((record = reader.next()) != null) {
        long size =
            (record.key() == null ? 0 : record.key().length)
                + (record.value() == null ? 0 : record.value().length);
        all.add(record, size);
        perTopic[record.topicIndex()].add(record, size);
        long ts = record.timestamp();
        inMilli = ts == currentMilli ? inMilli + 1 : 1;
        currentMilli = ts;
        peakMilli = Math.max(peakMilli, inMilli);
      }
      List<TopicSummary> topics = new ArrayList<>();
      for (int i = 0; i < perTopic.length; i++) {
        TopicCounter c = perTopic[i];
        topics.add(
            new TopicSummary(
                headerTopics.get(i),
                c.messages,
                c.bytes,
                c.first,
                c.last,
                c.maxPartition + 1,
                c.peakSecond));
      }
      return new ScenarioSummary(
          reader.header(),
          reader.version(),
          all.messages,
          all.first,
          all.last,
          all.maxPartition + 1,
          all.peakSecond,
          peakMilli,
          all.bytes,
          topics);
    }
  }

  public double averagePerSecond() {
    return rate(messages, firstTimestamp, lastTimestamp);
  }

  private static double rate(long messages, long first, long last) {
    long span = last - first;
    return span <= 0 ? messages : messages * 1000.0 / span;
  }

  /** A JSON object with every field. */
  public String toJson() {
    List<String> ranges = new ArrayList<>();
    List<String> topicJson = new ArrayList<>();
    for (TopicSummary t : topics) {
      List<String> topicRanges = new ArrayList<>();
      for (Map.Entry<Integer, ScenarioHeader.OffsetRange> e : t.topic().partitions().entrySet()) {
        topicRanges.add(rangeJson(t.topic().name(), e.getKey(), e.getValue()));
      }
      ranges.addAll(topicRanges);
      topicJson.add(
          String.format(
              Locale.ROOT,
              "{\"topic\": %s, \"timestampType\": %s, \"messages\": %d, \"bytes\": %d,"
                  + " \"firstTimestamp\": %d, \"lastTimestamp\": %d, \"startOffsetMillis\": %d,"
                  + " \"averagePerSecond\": %.1f, \"peakPerSecond\": %d, \"partitionCount\": %d,"
                  + " \"offsetRanges\": [%s]}",
              Json.quote(t.topic().name()),
              Json.quote(t.topic().timestampType()),
              t.messages(),
              t.bytes(),
              t.firstTimestamp(),
              t.lastTimestamp(),
              t.startOffsetMillis(firstTimestamp),
              t.averagePerSecond(),
              t.peakPerSecond(),
              t.partitions(),
              String.join(", ", topicRanges)));
    }
    return String.format(
        Locale.ROOT,
        """
        {
          "source": %s,
          "formatVersion": %d,
          "timestampType": %s,
          "createdAt": %s,
          "messages": %d,
          "bytes": %d,
          "firstTimestamp": %d,
          "lastTimestamp": %d,
          "spanSeconds": %.3f,
          "averagePerSecond": %.1f,
          "peakPerSecond": %d,
          "peakPerMillisecond": %d,
          "partitionCount": %d,
          "offsetRanges": [%s],
          "topics": [%s]
        }
        """,
        Json.quote(header.source()),
        version,
        Json.quote(header.timestampType()),
        Json.quote(header.createdAt().toString()),
        messages,
        bytes,
        firstTimestamp,
        lastTimestamp,
        (lastTimestamp - firstTimestamp) / 1000.0,
        averagePerSecond(),
        peakPerSecond,
        peakPerMillisecond,
        partitions,
        String.join(", ", ranges),
        String.join(", ", topicJson));
  }

  private static String rangeJson(String topic, int partition, ScenarioHeader.OffsetRange r) {
    return String.format(
        Locale.ROOT,
        "{\"topic\": %s, \"partition\": %d, \"firstOffset\": %d, \"lastOffset\": %d,"
            + " \"messages\": %d}",
        Json.quote(topic),
        partition,
        r.firstOffset(),
        r.lastOffset(),
        r.messages());
  }

  public String toText() {
    StringBuilder extra = new StringBuilder();
    for (TopicSummary t : topics) {
      extra.append(
          String.format(
              Locale.ROOT,
              "%n  topic %s: %d messages, %s, starts at +%.3f s, %.1f msg/s average, %d in the"
                  + " busiest second",
              t.topic().name(),
              t.messages(),
              t.topic().timestampType(),
              t.startOffsetMillis(firstTimestamp) / 1000.0,
              t.averagePerSecond(),
              t.peakPerSecond()));
      t.topic()
          .partitions()
          .forEach(
              (partition, r) ->
                  extra.append(
                      String.format(
                          Locale.ROOT,
                          "%n    partition %-5d offsets %d to %d (%d messages)",
                          partition,
                          r.firstOffset(),
                          r.lastOffset(),
                          r.messages())));
    }
    return summaryText() + extra;
  }

  private String summaryText() {
    return String.format(
        Locale.ROOT,
        """
        Scenario
          source          %s
          format version  %d
          timestamp type  %s
          created         %s
          messages        %d (%d bytes of keys and values)
          topics          %d
          partitions      %d
          span            %.3f s
          rate            %.1f msg/s average, %d in the busiest second, %d in the busiest ms""",
        header.source(),
        version,
        header.timestampType(),
        header.createdAt(),
        messages,
        bytes,
        topics.size(),
        partitions,
        (lastTimestamp - firstTimestamp) / 1000.0,
        averagePerSecond(),
        peakPerSecond,
        peakPerMillisecond);
  }
}
