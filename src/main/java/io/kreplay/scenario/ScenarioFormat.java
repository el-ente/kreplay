package io.kreplay.scenario;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Binary encoding shared by scenario files and the sorter's temporary chunk files.
 *
 * <p>A scenario file is: magic, version, header, then for every record a {@code 1} marker byte
 * followed by the record, and finally a {@code 0} marker byte followed by the record count. The
 * trailer makes truncated files detectable.
 *
 * <p>The header holds the source, timestamp type and creation time. Version 2 added the offset
 * range recorded from each partition. Version 3 replaced that with a table of topics (name,
 * timestamp type and offset ranges of each) and prefixed every record with the index of its topic
 * in that table, so one file can hold several topics on one timeline. Older files read as a single
 * topic named after their source.
 */
final class ScenarioFormat {
  static final int MAGIC = 0x4B52504C; // "KRPL"

  /**
   * Version written. Version 2 added per-partition offset ranges to the header; version 3 added
   * several topics per file.
   */
  static final int VERSION = 3;

  /** Oldest version still readable. */
  static final int MIN_VERSION = 1;

  static final int RECORD_MARKER = 1;
  static final int END_MARKER = 0;
  private static final int NULL_LENGTH = -1;

  private ScenarioFormat() {}

  static void writeHeader(DataOutputStream out, ScenarioHeader header) throws IOException {
    out.writeInt(MAGIC);
    out.writeInt(VERSION);
    out.writeUTF(header.source());
    out.writeUTF(header.timestampType());
    out.writeLong(header.createdAt().toEpochMilli());
    out.writeInt(header.topics().size());
    for (ScenarioHeader.Topic topic : header.topics()) {
      out.writeUTF(topic.name());
      out.writeUTF(topic.timestampType());
      writeOffsetRanges(out, topic.partitions());
    }
  }

  /**
   * Reads the header that follows the magic number and version.
   *
   * @param version the file's version, already validated
   */
  static ScenarioHeader readHeader(DataInputStream in, int version) throws IOException {
    String source = in.readUTF();
    String timestampType = in.readUTF();
    Instant createdAt = Instant.ofEpochMilli(in.readLong());
    if (version < 3) {
      Map<Integer, ScenarioHeader.OffsetRange> partitions =
          version >= 2 ? readOffsetRanges(in) : Map.of();
      return new ScenarioHeader(source, timestampType, createdAt, partitions);
    }
    int count = in.readInt();
    if (count <= 0) {
      throw new IOException("Corrupt scenario: topic count " + count);
    }
    List<ScenarioHeader.Topic> topics = new ArrayList<>(Math.min(count, 1024));
    for (int i = 0; i < count; i++) {
      topics.add(new ScenarioHeader.Topic(in.readUTF(), in.readUTF(), readOffsetRanges(in)));
    }
    try {
      return new ScenarioHeader(source, timestampType, createdAt, topics);
    } catch (IllegalArgumentException e) {
      throw new IOException("Corrupt scenario: " + e.getMessage(), e);
    }
  }

  private static void writeOffsetRanges(
      DataOutputStream out, Map<Integer, ScenarioHeader.OffsetRange> partitions)
      throws IOException {
    out.writeInt(partitions.size());
    for (var entry : partitions.entrySet()) {
      out.writeInt(entry.getKey());
      out.writeLong(entry.getValue().firstOffset());
      out.writeLong(entry.getValue().lastOffset());
      out.writeLong(entry.getValue().messages());
    }
  }

  private static Map<Integer, ScenarioHeader.OffsetRange> readOffsetRanges(DataInputStream in)
      throws IOException {
    int count = in.readInt();
    if (count < 0) {
      throw new IOException("Corrupt scenario: negative partition count " + count);
    }
    Map<Integer, ScenarioHeader.OffsetRange> partitions = new TreeMap<>();
    for (int i = 0; i < count; i++) {
      partitions.put(
          in.readInt(),
          new ScenarioHeader.OffsetRange(in.readLong(), in.readLong(), in.readLong()));
    }
    return partitions;
  }

  /** Writes a record in the current version's encoding. */
  static void writeRecord(DataOutputStream out, ScenarioRecord record) throws IOException {
    writeRecord(out, record, VERSION);
  }

  /** Writes a record in the encoding of {@code version}; older versions cannot store a topic. */
  static void writeRecord(DataOutputStream out, ScenarioRecord record, int version)
      throws IOException {
    if (version >= 3) {
      out.writeInt(record.topicIndex());
    } else if (record.topicIndex() != 0) {
      throw new IllegalArgumentException("Version " + version + " files hold a single topic");
    }
    out.writeLong(record.timestamp());
    out.writeInt(record.partition());
    out.writeLong(record.offset());
    writeBytes(out, record.key());
    writeBytes(out, record.value());
    out.writeInt(record.headers().size());
    for (ScenarioRecord.Header header : record.headers()) {
      out.writeUTF(header.key());
      writeBytes(out, header.value());
    }
  }

  /** Reads a record in the current version's encoding. */
  static ScenarioRecord readRecord(DataInputStream in) throws IOException {
    return readRecord(in, VERSION);
  }

  /** Reads a record in the encoding of {@code version}. */
  static ScenarioRecord readRecord(DataInputStream in, int version) throws IOException {
    int topicIndex = version >= 3 ? in.readInt() : 0;
    if (topicIndex < 0) {
      throw new IOException("Corrupt scenario: negative topic index " + topicIndex);
    }
    long timestamp = in.readLong();
    int partition = in.readInt();
    long offset = in.readLong();
    byte[] key = readBytes(in);
    byte[] value = readBytes(in);
    int headerCount = in.readInt();
    if (headerCount < 0) {
      throw new IOException("Corrupt scenario: negative header count " + headerCount);
    }
    List<ScenarioRecord.Header> headers = new ArrayList<>(headerCount);
    for (int i = 0; i < headerCount; i++) {
      headers.add(new ScenarioRecord.Header(in.readUTF(), readBytes(in)));
    }
    return new ScenarioRecord(timestamp, partition, offset, key, value, headers, topicIndex);
  }

  /** Reads the next marker, translating a clean EOF into a clear error about truncation. */
  static int readMarker(DataInputStream in) throws IOException {
    int marker = in.read();
    if (marker == -1) {
      throw new EOFException("Scenario file is truncated: end marker missing");
    }
    if (marker != RECORD_MARKER && marker != END_MARKER) {
      throw new IOException("Corrupt scenario: unexpected marker " + marker);
    }
    return marker;
  }

  private static void writeBytes(DataOutputStream out, byte[] bytes) throws IOException {
    if (bytes == null) {
      out.writeInt(NULL_LENGTH);
    } else {
      out.writeInt(bytes.length);
      out.write(bytes);
    }
  }

  private static byte[] readBytes(DataInputStream in) throws IOException {
    int length = in.readInt();
    if (length == NULL_LENGTH) {
      return null;
    }
    if (length < 0) {
      throw new IOException("Corrupt scenario: negative length " + length);
    }
    byte[] bytes = in.readNBytes(length);
    if (bytes.length != length) {
      throw new EOFException("Scenario file is truncated");
    }
    return bytes;
  }
}
