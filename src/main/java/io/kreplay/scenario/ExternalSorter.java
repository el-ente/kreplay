package io.kreplay.scenario;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.PriorityQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Sorts records into replay order without holding them all in memory. Records are buffered up to a
 * memory limit, then sorted and spilled to temporary chunk files, which are merged at the end.
 */
public final class ExternalSorter implements Closeable {
  private static final Logger log = LoggerFactory.getLogger(ExternalSorter.class);
  private static final int BUFFER_SIZE = 1 << 16;

  private final long memoryLimitBytes;
  private final Path tempDir;
  private final List<Path> chunks = new ArrayList<>();
  private List<ScenarioRecord> buffer = new ArrayList<>();
  private long bufferedBytes;
  private long size;

  public ExternalSorter(long memoryLimitBytes, Path tempDir) {
    if (memoryLimitBytes <= 0) {
      throw new IllegalArgumentException("memoryLimitBytes must be positive");
    }
    this.memoryLimitBytes = memoryLimitBytes;
    this.tempDir = tempDir;
  }

  public void add(ScenarioRecord record) throws IOException {
    buffer.add(record);
    bufferedBytes += record.estimatedSize();
    size++;
    if (bufferedBytes >= memoryLimitBytes) {
      spill();
    }
  }

  public long size() {
    return size;
  }

  int chunkCount() {
    return chunks.size();
  }

  /** Writes every record, in replay order, to the given writer. */
  public void writeTo(ScenarioWriter writer) throws IOException {
    buffer.sort(ScenarioRecord.REPLAY_ORDER);
    if (chunks.isEmpty()) {
      for (ScenarioRecord record : buffer) {
        writer.append(record);
      }
      return;
    }
    spill();
    log.info("Merging {} sorted chunks", chunks.size());
    List<ChunkReader> readers = new ArrayList<>();
    try {
      PriorityQueue<ChunkReader> queue =
          new PriorityQueue<>((a, b) -> ScenarioRecord.REPLAY_ORDER.compare(a.current, b.current));
      for (Path chunk : chunks) {
        ChunkReader reader = new ChunkReader(chunk);
        readers.add(reader);
        if (reader.advance()) {
          queue.add(reader);
        }
      }
      while (!queue.isEmpty()) {
        ChunkReader reader = queue.poll();
        writer.append(reader.current);
        if (reader.advance()) {
          queue.add(reader);
        }
      }
    } finally {
      for (ChunkReader reader : readers) {
        reader.in.close();
      }
    }
  }

  private void spill() throws IOException {
    if (buffer.isEmpty()) {
      return;
    }
    buffer.sort(ScenarioRecord.REPLAY_ORDER);
    Path chunk = Files.createTempFile(tempDir, "kreplay-chunk-", ".bin");
    chunks.add(chunk);
    try (DataOutputStream out =
        new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(chunk), BUFFER_SIZE))) {
      for (ScenarioRecord record : buffer) {
        out.writeByte(ScenarioFormat.RECORD_MARKER);
        ScenarioFormat.writeRecord(out, record);
      }
      out.writeByte(ScenarioFormat.END_MARKER);
    }
    log.debug("Spilled {} records ({} bytes estimated) to {}", buffer.size(), bufferedBytes, chunk);
    buffer = new ArrayList<>();
    bufferedBytes = 0;
  }

  @Override
  public void close() throws IOException {
    IOException failure = null;
    for (Path chunk : chunks) {
      try {
        Files.deleteIfExists(chunk);
      } catch (IOException e) {
        failure = e;
      }
    }
    chunks.clear();
    buffer = new ArrayList<>();
    if (failure != null) {
      throw failure;
    }
  }

  private static final class ChunkReader {
    final DataInputStream in;
    ScenarioRecord current;

    ChunkReader(Path path) throws IOException {
      this.in =
          new DataInputStream(new BufferedInputStream(Files.newInputStream(path), BUFFER_SIZE));
    }

    boolean advance() throws IOException {
      if (ScenarioFormat.readMarker(in) == ScenarioFormat.END_MARKER) {
        current = null;
        return false;
      }
      current = ScenarioFormat.readRecord(in);
      return true;
    }
  }
}
