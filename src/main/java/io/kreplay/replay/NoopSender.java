package io.kreplay.replay;

import io.kreplay.scenario.ScenarioRecord;

/**
 * Discards records. Used by {@code --dry-run} to measure the scheduler's own precision on a
 * machine, without a broker or a producer in the way.
 */
public final class NoopSender implements RecordSender {
  private long sent;

  @Override
  public void prepare() {}

  @Override
  public void send(ScenarioRecord record, long scheduledNanos, long sendNanos) {
    sent++;
  }

  public long sent() {
    return sent;
  }

  @Override
  public void flush() {}

  @Override
  public long failures() {
    return 0;
  }

  @Override
  public void close() {}
}
