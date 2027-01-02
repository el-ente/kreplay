package io.kreplay.scenario;

import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/**
 * One recorded Kafka message. Key, value and header values are kept as opaque bytes; kreplay never
 * deserializes them.
 *
 * @param timestamp the original record timestamp, in epoch milliseconds
 * @param partition the partition the record was read from
 * @param offset the offset of the record within its partition
 * @param key the record key, or {@code null}
 * @param value the record value, or {@code null} (a tombstone)
 * @param headers the record headers, in their original order
 * @param topicIndex the source topic, as an index into {@link ScenarioHeader#topics()}
 */
public record ScenarioRecord(
    long timestamp,
    int partition,
    long offset,
    byte[] key,
    byte[] value,
    List<Header> headers,
    int topicIndex) {

  /**
   * Orders records by timestamp, then topic, then partition, then offset, which makes sorting
   * stable. Records of different topics that share a millisecond have no recorded order between
   * them; ordering them by topic makes every replay of a file send them in the same order.
   */
  public static final Comparator<ScenarioRecord> REPLAY_ORDER =
      Comparator.comparingLong(ScenarioRecord::timestamp)
          .thenComparingInt(ScenarioRecord::topicIndex)
          .thenComparingInt(ScenarioRecord::partition)
          .thenComparingLong(ScenarioRecord::offset);

  public ScenarioRecord {
    Objects.requireNonNull(headers, "headers");
    headers = List.copyOf(headers);
    if (topicIndex < 0) {
      throw new IllegalArgumentException("topicIndex must not be negative: " + topicIndex);
    }
  }

  /** A record of the scenario's first (or only) topic. */
  public ScenarioRecord(
      long timestamp, int partition, long offset, byte[] key, byte[] value, List<Header> headers) {
    this(timestamp, partition, offset, key, value, headers, 0);
  }

  /** Approximate heap footprint, used to bound memory while sorting. */
  public long estimatedSize() {
    long size = 64;
    size += key == null ? 0 : key.length;
    size += value == null ? 0 : value.length;
    for (Header header : headers) {
      size +=
          48 + header.key().length() * 2L + (header.value() == null ? 0 : header.value().length);
    }
    return size;
  }

  /**
   * A record header.
   *
   * @param key the header key
   * @param value the header value, or {@code null}
   */
  public record Header(String key, byte[] value) {
    public Header {
      Objects.requireNonNull(key, "key");
    }
  }
}
