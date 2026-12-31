package io.kreplay.replay;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.Recorder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Summarizes lag per fixed time window, to show whether precision degrades over a long run. The
 * scheduler thread records into a wait-free HdrHistogram {@link Recorder}; a background thread
 * swaps it out at each window boundary, so no summarizing or logging happens on the timed path.
 */
final class IntervalLagRecorder implements AutoCloseable {
  private static final Logger log = LoggerFactory.getLogger(IntervalLagRecorder.class);

  private final long intervalNanos;
  private final Recorder recorder = new Recorder(LatencyStats.MAX_TRACKABLE_NANOS, 3);
  private final Recorder ackRecorder = new Recorder(LatencyStats.MAX_TRACKABLE_NANOS, 3);
  private final List<ReplayReport.Window> windows = new ArrayList<>();
  private final ScheduledExecutorService executor;
  private Histogram recycled;
  private Histogram recycledAck;
  private int index;

  IntervalLagRecorder(Duration interval) {
    this.intervalNanos = interval.toNanos();
    this.executor =
        Executors.newSingleThreadScheduledExecutor(
            r -> {
              Thread t = new Thread(r, "kreplay-interval-report");
              t.setDaemon(true);
              return t;
            });
  }

  /** Starts closing windows every interval, measured from {@code startNanos}. */
  void start(long startNanos) {
    long firstDelay = Math.max(0, startNanos + intervalNanos - System.nanoTime());
    executor.scheduleAtFixedRate(
        this::closeWindow, firstDelay, intervalNanos, TimeUnit.NANOSECONDS);
  }

  /** Called on the scheduler thread for every send. Wait-free. */
  void record(long lagNanos) {
    recorder.recordValue(LatencyStats.clamp(lagNanos));
  }

  /** Called on the producer's network thread for every acknowledged send. Wait-free. */
  void recordAck(long ackNanos) {
    ackRecorder.recordValue(LatencyStats.clamp(ackNanos));
  }

  private synchronized void closeWindow() {
    recycled = recorder.getIntervalHistogram(recycled);
    recycledAck = ackRecorder.getIntervalHistogram(recycledAck);
    long count = recycled.getTotalCount();
    Duration start = Duration.ofNanos(index * intervalNanos);
    index++;
    if (count == 0) {
      return;
    }
    ReplayReport.Window window =
        new ReplayReport.Window(
            start,
            Duration.ofNanos(intervalNanos),
            LatencyStats.summarize(recycled),
            LatencyStats.summarize(recycledAck));
    windows.add(window);
    log.info(
        "Window at {}: {} messages, lag p50 {} us, p99 {} us, p99.9 {} us, max {} us;"
            + " ack p99 {} us",
        start,
        count,
        window.lag().p50Micros(),
        window.lag().p99Micros(),
        window.lag().p999Micros(),
        window.lag().maxMicros(),
        window.ack().p99Micros());
  }

  /**
   * Stops the timer, closes the last partial window and returns every non-empty window. Call it
   * after the sender has been flushed, so the last window includes every acknowledgement.
   */
  synchronized List<ReplayReport.Window> finish() {
    executor.shutdownNow();
    closeWindow();
    return List.copyOf(windows);
  }

  @Override
  public void close() {
    executor.shutdownNow();
  }
}
