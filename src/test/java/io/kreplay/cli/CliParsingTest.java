package io.kreplay.cli;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.kreplay.record.EndPosition;
import io.kreplay.record.StartPosition;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

class CliParsingTest {
  @TempDir Path dir;

  @Test
  void parsesDurations() {
    DurationConverter c = new DurationConverter();
    assertThat(c.convert("150us")).isEqualTo(Duration.ofNanos(150_000));
    assertThat(c.convert("250ms")).isEqualTo(Duration.ofMillis(250));
    assertThat(c.convert("30s")).isEqualTo(Duration.ofSeconds(30));
    assertThat(c.convert("5m")).isEqualTo(Duration.ofMinutes(5));
    assertThat(c.convert("PT1H")).isEqualTo(Duration.ofHours(1));
    assertThatThrownBy(() -> c.convert("soon"))
        .isInstanceOf(CommandLine.TypeConversionException.class);
  }

  @Test
  void parsesSizes() {
    SizeConverter c = new SizeConverter();
    assertThat(c.convert("512")).isEqualTo(512L);
    assertThat(c.convert("4k")).isEqualTo(4096L);
    assertThat(c.convert("256m")).isEqualTo(256L << 20);
    assertThat(c.convert("2GB")).isEqualTo(2L << 30);
  }

  @Test
  void parsesPositions() {
    assertThat(StartPosition.parse("earliest")).isInstanceOf(StartPosition.Earliest.class);
    assertThat(StartPosition.parse("LATEST")).isInstanceOf(StartPosition.Latest.class);
    assertThat(StartPosition.parse("2026-01-02T03:04:05Z"))
        .isEqualTo(new StartPosition.At(Instant.parse("2026-01-02T03:04:05Z")));
    assertThat(EndPosition.parse("now")).isInstanceOf(EndPosition.Now.class);
    assertThatThrownBy(() -> EndPosition.parse("tomorrow"))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void mergesKafkaPropertiesInPriorityOrder() throws Exception {
    Path config = dir.resolve("client.properties");
    Files.writeString(config, "bootstrap.servers=file:9092\nsecurity.protocol=SASL_SSL\nacks=1\n");
    KafkaOptions options = new KafkaOptions();
    options.environment = java.util.Map.of();
    options.configFile = config;
    options.properties.put("acks", "all");

    Properties props = options.toProperties();
    assertThat(props.getProperty("bootstrap.servers")).isEqualTo("file:9092");
    assertThat(props.getProperty("security.protocol")).isEqualTo("SASL_SSL");
    assertThat(props.getProperty("acks")).isEqualTo("all");

    options.bootstrapServers = "flag:9092";
    assertThat(options.toProperties().getProperty("bootstrap.servers")).isEqualTo("flag:9092");
  }

  @Test
  void readsPropertiesFromPrefixedEnvironmentVariables() throws Exception {
    KafkaOptions options = new KafkaOptions();
    options.environment =
        java.util.Map.of(
            "KREPLAY_KAFKA_BOOTSTRAP_SERVERS", "env:9092",
            "KREPLAY_KAFKA_SASL_MECHANISM", "SCRAM-SHA-512",
            "PATH", "/usr/bin");
    options.properties.put("sasl.mechanism", "PLAIN");
    Properties props = options.toProperties();
    assertThat(props.getProperty("bootstrap.servers")).isEqualTo("env:9092");
    assertThat(props.getProperty("sasl.mechanism")).isEqualTo("PLAIN");
    assertThat(props.getProperty("path")).isNull();
    assertThat(props.getProperty("config.providers")).contains("env");
  }

  @Test
  void requiresBootstrapServers() {
    KafkaOptions options = new KafkaOptions();
    options.environment = java.util.Map.of();
    assertThatThrownBy(options::toProperties)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("bootstrap");
  }
}
