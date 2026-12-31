package io.kreplay.scenario;

import io.kreplay.util.Json;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Locale;

/**
 * Statistics about a scenario file, useful to understand the cadence before replaying it.
 *
 * @param header the file header
 * @param messages number of records
 * @param firstTimestamp timestamp of the first record, epoch ms
 * @param lastTimestamp timestamp of the last record, epoch ms
 * @param partitions number of distinct source partitions
 * @param peakPerSecond highest number of records within one calendar second
 * @param peakPerMillisecond highest number of records sharing one millisecond
 * @param bytes total key and value bytes
 */
public record ScenarioSummary(
    ScenarioHeader header,
    long messages,
    long firstTimestamp,
    long lastTimestamp,
    int partitions,
    long peakPerSecond,
    long peakPerMillisecond,
    long bytes) {

  /** Reads the whole file and computes its statistics. */
  public static ScenarioSummary of(Path path) throws IOException {
    try (ScenarioReader reader = new ScenarioReader(path)) {
      long messages = 0;
      long first = 0;
      long last = 0;
      long bytes = 0;
      int maxPartition = -1;
      long currentSecond = Long.MIN_VALUE;
      long inSecond = 0;
      long peakSecond = 0;
      long currentMilli = Long.MIN_VALUE;
      long inMilli = 0;
      long peakMilli = 0;
      ScenarioRecord record;
      while ((record = reader.next()) != null) {
        long ts = record.timestamp();
        if (messages == 0) {
          first = ts;
        }
        last = ts;
        messages++;
        bytes += (record.key() == null ? 0 : record.key().length);
        bytes += (record.value() == null ? 0 : record.value().length);
        maxPartition = Math.max(maxPartition, record.partition());
        long second = Math.floorDiv(ts, 1000);
        inSecond = second == currentSecond ? inSecond + 1 : 1;
        currentSecond = second;
        peakSecond = Math.max(peakSecond, inSecond);
        inMilli = ts == currentMilli ? inMilli + 1 : 1;
        currentMilli = ts;
        peakMilli = Math.max(peakMilli, inMilli);
      }
      return new ScenarioSummary(
          reader.header(), messages, first, last, maxPartition + 1, peakSecond, peakMilli, bytes);
    }
  }

  public double averagePerSecond() {
    long span = lastTimestamp - firstTimestamp;
    return span <= 0 ? messages : messages * 1000.0 / span;
  }

  /** A JSON object with every field. */
  public String toJson() {
    StringBuilder ranges = new StringBuilder();
    header
        .partitions()
        .forEach(
            (partition, r) -> {
              if (ranges.length() > 0) {
                ranges.append(", ");
              }
              ranges.append(
                  String.format(
                      Locale.ROOT,
                      "{\"partition\": %d, \"firstOffset\": %d, \"lastOffset\": %d,"
                          + " \"messages\": %d}",
                      partition,
                      r.firstOffset(),
                      r.lastOffset(),
                      r.messages()));
            });
    return String.format(
        Locale.ROOT,
        """
        {
          "source": %s,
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
          "offsetRanges": [%s]
        }
        """,
        Json.quote(header.source()),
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
        ranges);
  }

  public String toText() {
    StringBuilder ranges = new StringBuilder();
    header
        .partitions()
        .forEach(
            (partition, r) ->
                ranges.append(
                    String.format(
                        Locale.ROOT,
                        "%n  partition %-5d offsets %d to %d (%d messages)",
                        partition,
                        r.firstOffset(),
                        r.lastOffset(),
                        r.messages())));
    return summaryText() + ranges;
  }

  private String summaryText() {
    return String.format(
        Locale.ROOT,
        """
        Scenario
          source          %s
          timestamp type  %s
          created         %s
          messages        %d (%d bytes of keys and values)
          partitions      %d
          span            %.3f s
          rate            %.1f msg/s average, %d in the busiest second, %d in the busiest ms""",
        header.source(),
        header.timestampType(),
        header.createdAt(),
        messages,
        bytes,
        partitions,
        (lastTimestamp - firstTimestamp) / 1000.0,
        averagePerSecond(),
        peakPerSecond,
        peakPerMillisecond);
  }
}
