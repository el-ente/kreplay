package io.kreplay.scenario;

import java.time.Instant;
import java.util.Objects;

/**
 * Metadata stored at the start of a scenario file.
 *
 * @param source a free-form description of where the records came from, such as the topic name
 * @param timestampType the Kafka timestamp type of the source records ({@code CreateTime}, {@code
 *     LogAppendTime}, {@code Mixed}, {@code Synthetic} or {@code Unknown})
 * @param createdAt when the scenario file was written
 */
public record ScenarioHeader(String source, String timestampType, Instant createdAt) {
  public ScenarioHeader {
    Objects.requireNonNull(source, "source");
    Objects.requireNonNull(timestampType, "timestampType");
    Objects.requireNonNull(createdAt, "createdAt");
  }
}
