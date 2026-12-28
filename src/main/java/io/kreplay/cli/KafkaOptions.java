package io.kreplay.cli;

import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import picocli.CommandLine.Option;

/**
 * Kafka client settings shared by every command. Any client property works, so SASL, TLS and other
 * cluster setups need no special support.
 */
public final class KafkaOptions {
  @Option(
      names = {"-b", "--bootstrap-servers"},
      description = "Kafka bootstrap servers. Overrides bootstrap.servers from --config.")
  String bootstrapServers;

  @Option(
      names = {"-c", "--config"},
      paramLabel = "FILE",
      description = "Kafka client properties file (security, timeouts, anything the client takes).")
  Path configFile;

  @Option(
      names = {"-X", "--property"},
      paramLabel = "KEY=VALUE",
      description = "A Kafka client property. Repeatable; overrides --config.")
  Map<String, String> properties = new LinkedHashMap<>();

  /** Merges, in increasing priority: the config file, {@code -X} properties, the bootstrap flag. */
  public Properties toProperties() throws IOException {
    Properties props = new Properties();
    if (configFile != null) {
      if (!Files.isReadable(configFile)) {
        throw new IllegalArgumentException("Cannot read Kafka config file " + configFile);
      }
      try (Reader reader = Files.newBufferedReader(configFile)) {
        props.load(reader);
      }
    }
    props.putAll(properties);
    if (bootstrapServers != null) {
      props.put("bootstrap.servers", bootstrapServers);
    }
    String servers = props.getProperty("bootstrap.servers");
    if (servers == null || servers.isBlank()) {
      throw new IllegalArgumentException(
          "No bootstrap servers: pass --bootstrap-servers or set bootstrap.servers in --config");
    }
    return props;
  }
}
