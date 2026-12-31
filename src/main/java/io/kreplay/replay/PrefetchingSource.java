package io.kreplay.replay;

import io.kreplay.scenario.ScenarioReader;
import io.kreplay.scenario.ScenarioRecord;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Decodes the scenario on a background thread, so that file I/O and decoding never run on the
 * scheduler thread. The decoded records kept ahead of the scheduler are bounded in bytes, so memory
 * use does not depend on the size of the scenario or of its messages.
 */
final class PrefetchingSource implements AutoCloseable {
  private static final Object END = new Object();
  private static final int BATCH_SIZE = 4_096;
  private static final long RELEASE_CHUNK_BYTES = 1 << 20;

  private final ScenarioReader reader;
  private final long maxBytes;
  private final BlockingQueue<Object> queue = new LinkedBlockingQueue<>();
  private final ArrayDeque<Object> local = new ArrayDeque<>(BATCH_SIZE);
  private final CountDownLatch primed = new CountDownLatch(1);
  private final ReentrantLock lock = new ReentrantLock();
  private final Condition notFull = lock.newCondition();
  private final Thread thread;
  private long bufferedBytes; // guarded by lock
  private long pendingRelease; // scheduler thread only
  private volatile Throwable failure;
  private volatile boolean closed;
  private long starvations;

  /**
   * @param maxBytes approximate heap budget for decoded records waiting to be sent. A single record
   *     larger than the budget is still accepted, alone.
   */
  PrefetchingSource(ScenarioReader reader, long maxBytes) {
    if (maxBytes <= 0) {
      throw new IllegalArgumentException("maxBytes must be positive");
    }
    this.reader = reader;
    this.maxBytes = maxBytes;
    this.thread = new Thread(this::load, "kreplay-reader");
    this.thread.setDaemon(true);
  }

  void start() {
    thread.start();
  }

  /** Waits until the buffer is full or the whole scenario has been loaded. */
  void awaitPrimed() throws InterruptedException {
    primed.await();
    rethrowFailure();
  }

  /**
   * Returns the next record, or {@code null} at the end of the scenario. Records are moved from the
   * shared queue in batches and their bytes are released in chunks, so the scheduler thread rarely
   * takes a lock shared with the reader thread.
   */
  ScenarioRecord take() throws InterruptedException {
    Object next = local.poll();
    if (next == null) {
      releasePending();
      if (queue.drainTo(local, BATCH_SIZE) == 0) {
        rethrowFailure();
        starvations++;
        local.add(queue.take());
      }
      next = local.poll();
    }
    if (next == END) {
      rethrowFailure();
      local.addFirst(END); // keep returning null on later calls
      return null;
    }
    ScenarioRecord record = (ScenarioRecord) next;
    pendingRelease += record.estimatedSize();
    if (pendingRelease >= RELEASE_CHUNK_BYTES) {
      releasePending();
    }
    return record;
  }

  private void releasePending() {
    if (pendingRelease == 0) {
      return;
    }
    lock.lock();
    try {
      bufferedBytes -= pendingRelease;
      notFull.signalAll();
    } finally {
      lock.unlock();
    }
    pendingRelease = 0;
  }

  /** Times {@link #take()} had to wait for the reader. Only meaningful on the consuming thread. */
  long starvations() {
    return starvations;
  }

  /** Bytes currently accounted as buffered. For tests. */
  long bufferedBytes() {
    lock.lock();
    try {
      return bufferedBytes;
    } finally {
      lock.unlock();
    }
  }

  private void load() {
    try {
      ScenarioRecord record;
      while (!closed && (record = reader.next()) != null) {
        long size = record.estimatedSize();
        lock.lock();
        try {
          while (bufferedBytes > 0 && bufferedBytes + size > maxBytes && !closed) {
            primed.countDown();
            notFull.await();
          }
          bufferedBytes += size;
        } finally {
          lock.unlock();
        }
        queue.put(record);
      }
    } catch (IOException | RuntimeException e) {
      failure = e;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      primed.countDown();
      queue.add(END);
    }
  }

  private void rethrowFailure() {
    Throwable t = failure;
    if (t != null) {
      throw new IllegalStateException("Failed to read scenario: " + t.getMessage(), t);
    }
  }

  @Override
  public void close() {
    closed = true;
    thread.interrupt();
  }
}
