package io.kreplay.scenario;

import java.io.BufferedInputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.zip.GZIPInputStream;

/** Reads a scenario file written by {@link ScenarioWriter}, one record at a time. */
public final class ScenarioReader implements Closeable {
  private static final int BUFFER_SIZE = 1 << 16;

  private final DataInputStream in;
  private final ScenarioHeader header;
  private final int version;
  private long count;
  private boolean finished;

  public ScenarioReader(Path path) throws IOException {
    InputStream raw = Files.newInputStream(path);
    try {
      if (ScenarioWriter.isCompressed(path)) {
        raw = new GZIPInputStream(raw, BUFFER_SIZE);
      }
      this.in = new DataInputStream(new BufferedInputStream(raw, BUFFER_SIZE));
      int magic = in.readInt();
      if (magic != ScenarioFormat.MAGIC) {
        throw new IOException(path + " is not a kreplay scenario file");
      }
      int version = in.readInt();
      if (version < ScenarioFormat.MIN_VERSION || version > ScenarioFormat.VERSION) {
        throw new IOException(
            "Unsupported scenario version "
                + version
                + " in "
                + path
                + "; this kreplay reads versions "
                + ScenarioFormat.MIN_VERSION
                + " to "
                + ScenarioFormat.VERSION);
      }
      this.version = version;
      this.header = ScenarioFormat.readHeader(in, version);
    } catch (IOException | RuntimeException e) {
      raw.close();
      throw e;
    }
  }

  public ScenarioHeader header() {
    return header;
  }

  /** The file format version of this file. */
  public int version() {
    return version;
  }

  /**
   * Returns the next record, or {@code null} once the end of the file is reached and the record
   * count in the trailer has been verified.
   */
  public ScenarioRecord next() throws IOException {
    if (finished) {
      return null;
    }
    if (ScenarioFormat.readMarker(in) == ScenarioFormat.END_MARKER) {
      long expected = in.readLong();
      if (expected != count) {
        throw new IOException(
            "Corrupt scenario: trailer says " + expected + " records, read " + count);
      }
      finished = true;
      return null;
    }
    count++;
    ScenarioRecord record = ScenarioFormat.readRecord(in, version);
    if (record.topicIndex() >= header.topics().size()) {
      throw new IOException(
          "Corrupt scenario: record refers to topic "
              + record.topicIndex()
              + " but the header lists "
              + header.topics().size());
    }
    return record;
  }

  @Override
  public void close() throws IOException {
    in.close();
  }
}
