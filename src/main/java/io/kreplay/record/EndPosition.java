package io.kreplay.record;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Locale;

/** Where recording stops in each partition. */
public sealed interface EndPosition {

  /** The end of each partition as of when recording starts. */
  record Now() implements EndPosition {}

  /**
   * Records with timestamps before the instant. If the instant is in the future, recording waits
   * for it, which makes a live capture.
   */
  record At(Instant instant) implements EndPosition {}

  /** Parses {@code now} or an ISO-8601 instant. */
  static EndPosition parse(String value) {
    if (value.trim().toLowerCase(Locale.ROOT).equals("now")) {
      return new Now();
    }
    try {
      return new At(Instant.parse(value.trim()));
    } catch (DateTimeParseException e) {
      throw new IllegalArgumentException("Expected now or an ISO-8601 instant, got: " + value, e);
    }
  }
}
