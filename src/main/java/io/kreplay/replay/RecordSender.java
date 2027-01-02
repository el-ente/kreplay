package io.kreplay.replay;

import io.kreplay.scenario.ScenarioRecord;
import java.util.function.LongConsumer;

/** Publishes replayed records. Implementations must not block the scheduler thread. */
public interface RecordSender extends AutoCloseable {

  /** Called once before the timed run starts, to fetch metadata and open connections. */
  void prepare();

  /**
   * Hands a record to the transport asynchronously.
   *
   * @param record the record to publish
   * @param scheduledNanos the {@link System#nanoTime()} at which the record was due
   * @param sendNanos the {@link System#nanoTime()} at which the send was issued
   */
  void send(ScenarioRecord record, long scheduledNanos, long sendNanos);

  /**
   * Registers a callback that receives, for each acknowledged record, the nanoseconds from the send
   * to the broker's acknowledgement. Senders without acknowledgements ignore it. Called once,
   * before the first {@link #send}; the callback may run on any thread.
   */
  default void onAck(LongConsumer ackNanos) {}

  /**
   * An error after which sending cannot succeed, such as failed authentication or a missing
   * permission, or {@code null}. The replay stops as soon as one is reported.
   */
  default Throwable fatalError() {
    return null;
  }

  /** Identifier stamped on every record of this run, or {@code null} if none. */
  default String runId() {
    return null;
  }

  /** Blocks until every record handed to {@link #send} is acknowledged or has failed. */
  void flush();

  /** Number of records that could not be delivered. */
  long failures();

  /**
   * Number of records of the scenario topic with this index that could not be delivered. Senders
   * that do not track it return 0.
   */
  default long failures(int topicIndex) {
    return 0;
  }

  /**
   * The topic that records of the scenario topic with this index are published to, or {@code null}
   * for senders that publish nowhere.
   */
  default String target(int topicIndex) {
    return null;
  }

  @Override
  void close();
}
