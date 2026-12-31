package io.kreplay.scenario;

import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.zip.GZIPOutputStream;

/**
 * Writes a scenario file. Records must be appended in replay order (non-decreasing timestamp).
 *
 * <p>Data goes to a temporary file next to the target. {@link #commit()} writes the trailer and
 * moves it into place atomically; {@link #close()} without a commit discards it, so a failed
 * recording never leaves a half-written scenario behind. A path ending in {@code .gz} is
 * compressed.
 */
public final class ScenarioWriter implements Closeable {
  private static final int BUFFER_SIZE = 1 << 16;

  private final Path target;
  private final Path temp;
  private final DataOutputStream out;
  private long count;
  private long lastTimestamp = Long.MIN_VALUE;
  private boolean committed;
  private boolean closed;

  public ScenarioWriter(Path target, ScenarioHeader header) throws IOException {
    this.target = target.toAbsolutePath();
    Path dir = this.target.getParent();
    Files.createDirectories(dir);
    this.temp = Files.createTempFile(dir, "." + this.target.getFileName(), ".tmp");
    OutputStream raw = Files.newOutputStream(temp);
    try {
      if (isCompressed(target)) {
        raw = new GZIPOutputStream(raw, BUFFER_SIZE);
      }
      this.out = new DataOutputStream(new BufferedOutputStream(raw, BUFFER_SIZE));
      out.writeInt(ScenarioFormat.MAGIC);
      out.writeInt(ScenarioFormat.VERSION);
      out.writeUTF(header.source());
      out.writeUTF(header.timestampType());
      out.writeLong(header.createdAt().toEpochMilli());
      out.writeInt(header.partitions().size());
      for (var entry : header.partitions().entrySet()) {
        out.writeInt(entry.getKey());
        out.writeLong(entry.getValue().firstOffset());
        out.writeLong(entry.getValue().lastOffset());
        out.writeLong(entry.getValue().messages());
      }
    } catch (IOException | RuntimeException e) {
      raw.close();
      Files.deleteIfExists(temp);
      throw e;
    }
  }

  static boolean isCompressed(Path path) {
    return path.getFileName().toString().endsWith(".gz");
  }

  /** Appends a record. */
  public void append(ScenarioRecord record) throws IOException {
    if (committed || closed) {
      throw new IllegalStateException("Writer is already closed");
    }
    if (record.timestamp() < lastTimestamp) {
      throw new IllegalArgumentException(
          "Records must be appended in timestamp order: "
              + record.timestamp()
              + " < "
              + lastTimestamp);
    }
    lastTimestamp = record.timestamp();
    out.writeByte(ScenarioFormat.RECORD_MARKER);
    ScenarioFormat.writeRecord(out, record);
    count++;
  }

  public long count() {
    return count;
  }

  /** Writes the trailer and atomically moves the file to its target path. */
  public void commit() throws IOException {
    if (committed || closed) {
      throw new IllegalStateException("Writer is already closed");
    }
    out.writeByte(ScenarioFormat.END_MARKER);
    out.writeLong(count);
    out.close();
    committed = true;
    try {
      Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    } catch (IOException e) {
      Files.deleteIfExists(temp);
      throw e;
    }
  }

  /** Discards the file unless {@link #commit()} succeeded. */
  @Override
  public void close() throws IOException {
    if (closed) {
      return;
    }
    closed = true;
    if (!committed) {
      try {
        out.close();
      } finally {
        Files.deleteIfExists(temp);
      }
    }
  }
}
