package io.kreplay.scenario;

import java.time.Instant;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

/**
 * Metadata stored at the start of a scenario file.
 *
 * @param source a free-form description of where the records came from, such as the recorded topic
 *     names separated by commas
 * @param timestampType the Kafka timestamp type of the source records ({@code CreateTime}, {@code
 *     LogAppendTime}, {@code Mixed}, {@code Synthetic} or {@code Unknown}), across every topic
 * @param createdAt when the scenario file was written
 * @param topics the source topics, in the order records refer to them by {@link
 *     ScenarioRecord#topicIndex()}. Files written before version 3 have a single topic named after
 *     their source.
 */
public record ScenarioHeader(
    String source, String timestampType, Instant createdAt, List<Topic> topics) {

  public ScenarioHeader {
    Objects.requireNonNull(source, "source");
    Objects.requireNonNull(timestampType, "timestampType");
    Objects.requireNonNull(createdAt, "createdAt");
    topics = List.copyOf(topics);
    if (topics.isEmpty()) {
      throw new IllegalArgumentException("A scenario needs at least one topic");
    }
    Set<String> names = new HashSet<>();
    for (Topic topic : topics) {
      if (!names.add(topic.name())) {
        throw new IllegalArgumentException("Topic " + topic.name() + " appears twice");
      }
    }
  }

  /** A single-topic header with no offset ranges, the topic named after {@code source}. */
  public ScenarioHeader(String source, String timestampType, Instant createdAt) {
    this(source, timestampType, createdAt, Map.of());
  }

  /** A single-topic header, the topic named after {@code source}, with its offset ranges. */
  public ScenarioHeader(
      String source,
      String timestampType,
      Instant createdAt,
      Map<Integer, OffsetRange> partitions) {
    this(source, timestampType, createdAt, List.of(new Topic(source, timestampType, partitions)));
  }

  /** Names of the source topics, indexed like {@link #topics()}. */
  public List<String> topicNames() {
    return topics.stream().map(Topic::name).toList();
  }

  /**
   * One source topic.
   *
   * @param name the topic name (for synthetic scenarios, a description)
   * @param timestampType the timestamp type of this topic's records
   * @param partitions for recorded scenarios, the offset range read from each partition that had
   *     records; empty for synthetic scenarios and files written by version 1
   */
  public record Topic(String name, String timestampType, Map<Integer, OffsetRange> partitions) {
    public Topic {
      Objects.requireNonNull(name, "name");
      Objects.requireNonNull(timestampType, "timestampType");
      partitions = Collections.unmodifiableMap(new TreeMap<>(partitions));
    }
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
