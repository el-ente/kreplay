package io.kreplay.replay;

import io.kreplay.scenario.ScenarioReader;
import io.kreplay.scenario.ScenarioRecord;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;

/**
 * Decodes the scenario on a background thread into a bounded queue, so that file I/O and decoding
 * never run on the scheduler thread.
 */
final class PrefetchingSource implements AutoCloseable {
  private static final Object END = new Object();
  private static final int BATCH_SIZE = 4_096;

  private final ScenarioReader reader;
  private final BlockingQueue<Object> queue;
  private final ArrayDeque<Object> local = new ArrayDeque<>(BATCH_SIZE);
  private final CountDownLatch primed = new CountDownLatch(1);
  private final Thread thread;
  private volatile Throwable failure;
  private volatile boolean closed;
  private long starvations;

  PrefetchingSource(ScenarioReader reader, int capacity) {
    this.reader = reader;
    this.queue = new ArrayBlockingQueue<>(capacity);
    this.thread = new Thread(this::load, "kreplay-reader");
    this.thread.setDaemon(true);
  }

  void start() {
    thread.start();
  }

  /** Waits until the queue is full or the whole scenario has been loaded. */
  void awaitPrimed() throws InterruptedException {
    primed.await();
    rethrowFailure();
  }

  /**
   * Returns the next record, or {@code null} at the end of the scenario. Records are moved from the
   * shared queue in batches, so the scheduler thread takes the queue's lock rarely instead of
   * contending with the reader thread on every record.
   */
  ScenarioRecord take() throws InterruptedException {
    Object next = local.poll();
    if (next == null) {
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
    return (ScenarioRecord) next;
  }

  /** Times {@link #take()} had to wait for the reader. Only meaningful on the consuming thread. */
  long starvations() {
    return starvations;
  }

  private void load() {
    try {
      ScenarioRecord record;
      while (!closed && (record = reader.next()) != null) {
        if (!queue.offer(record)) {
          primed.countDown();
          queue.put(record);
        }
      }
    } catch (IOException | RuntimeException e) {
      failure = e;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      primed.countDown();
      try {
        queue.put(END);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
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
