package io.kreplay.record;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Locale;

/** Where recording starts in each partition. */
public sealed interface StartPosition {

  /** The first available offset. */
  record Earliest() implements StartPosition {}

  /** The end of the log: only records produced after recording starts. */
  record Latest() implements StartPosition {}

  /** The first record whose timestamp is at or after the instant. */
  record At(Instant instant) implements StartPosition {}

  /** Parses {@code earliest}, {@code latest} or an ISO-8601 instant. */
  static StartPosition parse(String value) {
    return switch (value.trim().toLowerCase(Locale.ROOT)) {
      case "earliest" -> new Earliest();
      case "latest" -> new Latest();
      default -> {
        try {
          yield new At(Instant.parse(value.trim()));
        } catch (DateTimeParseException e) {
          throw new IllegalArgumentException(
              "Expected earliest, latest or an ISO-8601 instant, got: " + value, e);
        }
      }
    };
  }
}
