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

  @Test
  void invalidArgumentsExitWithUsage() {
    assertThat(io.kreplay.Main.run("replay", "--no-such-option")).isEqualTo(ExitCodes.USAGE);
    assertThat(io.kreplay.Main.run("record", "-o", "x.krpl")).isEqualTo(ExitCodes.USAGE);
  }

  @Test
  void recordAcceptsRepeatedAndCommaSeparatedTopics() {
    RecordCommand command = new RecordCommand();
    new CommandLine(command).parseArgs("-b", "x:9092", "-o", "s.krpl", "-t", "a,b", "-t", "c");
    assertThat(command.topics).containsExactly("a", "b", "c");
  }

  @Test
  void replayParsesTopicMaps() {
    ReplayCommand command = new ReplayCommand();
    new CommandLine(command)
        .parseArgs("-i", "s.krpl", "--topic-map", "a=x,b=y", "--topic-map", "c=z");
    assertThat(command.topicMap)
        .containsExactly(
            java.util.Map.entry("a", "x"),
            java.util.Map.entry("b", "y"),
            java.util.Map.entry("c", "z"));
  }

  @Test
  void replayRejectsTargetsThatDoNotCoverTheScenarioAsInvalidArguments() throws Exception {
    Path file = dir.resolve("multi.krpl");
    io.kreplay.scenario.ScenarioHeader header =
        new io.kreplay.scenario.ScenarioHeader(
            "orders,payments",
            "CreateTime",
            Instant.now(),
            java.util.List.of(
                new io.kreplay.scenario.ScenarioHeader.Topic(
                    "orders", "CreateTime", java.util.Map.of()),
                new io.kreplay.scenario.ScenarioHeader.Topic(
                    "payments", "CreateTime", java.util.Map.of())));
    try (var writer = new io.kreplay.scenario.ScenarioWriter(file, header)) {
      writer.commit();
    }
    String in = file.toString();
    assertThat(io.kreplay.Main.run("replay", "-b", "x:1", "-i", in, "-t", "t"))
        .isEqualTo(ExitCodes.USAGE);
    assertThat(io.kreplay.Main.run("replay", "-b", "x:1", "-i", in, "--topic-map", "orders=o"))
        .isEqualTo(ExitCodes.USAGE);
    assertThat(
            io.kreplay.Main.run(
                "replay", "-b", "x:1", "-i", in, "--keep-topic-names", "--warm-up-topic", "orders"))
        .isEqualTo(ExitCodes.USAGE);
    // A dry run needs no targets.
    assertThat(io.kreplay.Main.run("replay", "-i", in, "--dry-run", "--warm-up", "0s"))
        .isEqualTo(ExitCodes.OK);
  }
}
