package io.kreplay.scenario;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Metadata stored at the start of a scenario file.
 *
 * @param source a free-form description of where the records came from, such as the topic name
 * @param timestampType the Kafka timestamp type of the source records ({@code CreateTime}, {@code
 *     LogAppendTime}, {@code Mixed}, {@code Synthetic} or {@code Unknown})
 * @param createdAt when the scenario file was written
 * @param partitions for recorded scenarios, the offset range read from each source partition; empty
 *     for synthetic scenarios and files written by older versions
 */
public record ScenarioHeader(
    String source, String timestampType, Instant createdAt, Map<Integer, OffsetRange> partitions) {

  public ScenarioHeader {
    Objects.requireNonNull(source, "source");
    Objects.requireNonNull(timestampType, "timestampType");
    Objects.requireNonNull(createdAt, "createdAt");
    partitions = java.util.Collections.unmodifiableMap(new TreeMap<>(partitions));
  }

  public ScenarioHeader(String source, String timestampType, Instant createdAt) {
    this(source, timestampType, createdAt, Map.of());
  }

  /**
   * The records read from one source partition.
   *
   * @param firstOffset offset of the first record recorded
   * @param lastOffset offset of the last record recorded, inclusive
   * @param messages records recorded (fewer than the offset span on compacted or transactional
   *     topics)
   */
  public record OffsetRange(long firstOffset, long lastOffset, long messages) {}
}
