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

  /** Environment variables with this prefix become client properties. */
  static final String ENV_PREFIX = "KREPLAY_KAFKA_";

  /** Config providers enabled by default, so values can reference secrets outside the file. */
  static final Map<String, String> CONFIG_PROVIDERS =
      Map.of(
          "env", "org.apache.kafka.common.config.provider.EnvVarConfigProvider",
          "file", "org.apache.kafka.common.config.provider.FileConfigProvider",
          "dir", "org.apache.kafka.common.config.provider.DirectoryConfigProvider");

  Map<String, String> environment = System.getenv();

  /** Class names of the default config providers. */
  public static java.util.Collection<String> configProviderClasses() {
    return CONFIG_PROVIDERS.values();
  }

  /**
   * Merges, in increasing priority: the config file, {@code KREPLAY_KAFKA_*} environment variables,
   * {@code -X} properties and the bootstrap flag. Values can reference secrets with Kafka config
   * providers, enabled by default: {@code ${env:VAR}}, {@code ${file:/path:key}} and {@code
   * ${dir:/path:file}}.
   */
  public Properties toProperties() throws IOException {
    Properties props = new Properties();
    props.put("config.providers", String.join(",", CONFIG_PROVIDERS.keySet()));
    CONFIG_PROVIDERS.forEach(
        (name, type) -> props.put("config.providers." + name + ".class", type));
    if (configFile != null) {
      if (!Files.isReadable(configFile)) {
        throw new IllegalArgumentException("Cannot read Kafka config file " + configFile);
      }
      try (Reader reader = Files.newBufferedReader(configFile)) {
        props.load(reader);
      }
    }
    props.putAll(fromEnvironment(environment));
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

  /**
   * Maps {@code KREPLAY_KAFKA_SASL_MECHANISM=SCRAM-SHA-512} to {@code
   * sasl.mechanism=SCRAM-SHA-512}: the prefix is dropped, the rest lower-cased and underscores
   * become dots.
   */
  static Map<String, String> fromEnvironment(Map<String, String> env) {
    Map<String, String> out = new LinkedHashMap<>();
    env.forEach(
        (name, value) -> {
          if (name.startsWith(ENV_PREFIX) && name.length() > ENV_PREFIX.length()) {
            String key =
                name.substring(ENV_PREFIX.length())
                    .toLowerCase(java.util.Locale.ROOT)
                    .replace('_', '.');
            out.put(key, value);
          }
        });
    return out;
  }
}
