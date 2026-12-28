package io.kreplay.replay;

import org.HdrHistogram.Histogram;
import org.HdrHistogram.Recorder;

/**
 * Like {@link LatencyStats}, but safe to record into from any thread without locking. Used for
 * acknowledgement latencies, which arrive on the producer's network thread.
 */
final class ConcurrentLatencyStats {
  private final Recorder recorder = new Recorder(LatencyStats.MAX_TRACKABLE_NANOS, 3);
  private final Histogram total = new Histogram(LatencyStats.MAX_TRACKABLE_NANOS, 3);
  private Histogram recycled;

  void record(long nanos) {
    recorder.recordValue(LatencyStats.clamp(nanos));
  }

  /** Summarizes everything recorded so far. */
  synchronized LatencyStats.Summary summary() {
    recycled = recorder.getIntervalHistogram(recycled);
    total.add(recycled);
    return LatencyStats.summarize(total);
  }
}
