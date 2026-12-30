package io.kreplay.scenario;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Binary encoding shared by scenario files and the sorter's temporary chunk files.
 *
 * <p>A scenario file is: magic, version, header (source, timestamp type, creation time and, from
 * version 2, the offset range recorded from each partition), then for every record a {@code 1}
 * marker byte followed by the record, and finally a {@code 0} marker byte followed by the record
 * count. The trailer makes truncated files detectable.
 */
final class ScenarioFormat {
  static final int MAGIC = 0x4B52504C; // "KRPL"

  /** Version written. Version 2 added per-partition offset ranges to the header. */
  static final int VERSION = 2;

  /** Oldest version still readable. */
  static final int MIN_VERSION = 1;

  static final int RECORD_MARKER = 1;
  static final int END_MARKER = 0;
  private static final int NULL_LENGTH = -1;

  private ScenarioFormat() {}

  static void writeRecord(DataOutputStream out, ScenarioRecord record) throws IOException {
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

  static ScenarioRecord readRecord(DataInputStream in) throws IOException {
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
    return new ScenarioRecord(timestamp, partition, offset, key, value, headers);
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
