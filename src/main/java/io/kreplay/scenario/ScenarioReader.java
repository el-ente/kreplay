package io.kreplay.scenario;

import java.io.BufferedInputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Map;
import java.util.TreeMap;
import java.util.zip.GZIPInputStream;

/** Reads a scenario file written by {@link ScenarioWriter}, one record at a time. */
public final class ScenarioReader implements Closeable {
  private static final int BUFFER_SIZE = 1 << 16;

  private final DataInputStream in;
  private final ScenarioHeader header;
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
      String source = in.readUTF();
      String timestampType = in.readUTF();
      Instant createdAt = Instant.ofEpochMilli(in.readLong());
      Map<Integer, ScenarioHeader.OffsetRange> partitions = new TreeMap<>();
      if (version >= 2) {
        int count = in.readInt();
        if (count < 0) {
          throw new IOException("Corrupt scenario: negative partition count " + count);
        }
        for (int i = 0; i < count; i++) {
          partitions.put(
              in.readInt(),
              new ScenarioHeader.OffsetRange(in.readLong(), in.readLong(), in.readLong()));
        }
      }
      this.header = new ScenarioHeader(source, timestampType, createdAt, partitions);
    } catch (IOException | RuntimeException e) {
      raw.close();
      throw e;
    }
  }

  public ScenarioHeader header() {
    return header;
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
    return ScenarioFormat.readRecord(in);
  }

  @Override
  public void close() throws IOException {
    in.close();
  }
}
