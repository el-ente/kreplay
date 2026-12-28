package io.kreplay.replay;

import io.kreplay.scenario.ScenarioRecord;

/** Publishes replayed records. Implementations must not block the scheduler thread. */
public interface RecordSender extends AutoCloseable {

  /** Called once before the timed run starts, to fetch metadata and open connections. */
  void prepare();

  /**
   * Hands a record to the transport asynchronously.
   *
   * @param record the record to publish
   * @param sendNanos the {@link System#nanoTime()} at which the send was issued
   */
  void send(ScenarioRecord record, long sendNanos);

  /** Blocks until every record handed to {@link #send} is acknowledged or has failed. */
  void flush();

  /** Number of records that could not be delivered. */
  long failures();

  @Override
  void close();
}
