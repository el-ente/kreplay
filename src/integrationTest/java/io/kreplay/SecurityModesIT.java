package io.kreplay;

import static org.assertj.core.api.Assertions.assertThat;

import io.kreplay.scenario.ScenarioSummary;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Runs replay, record and cadence through the command line against every security setup a Kafka
 * client supports without extra libraries, using only a client properties file. Kerberos (GSSAPI)
 * is not covered here because it needs a KDC.
 */
class SecurityModesIT {
  @TempDir static Path dir;
  static SecureKafka kafka;
  static Path scenario;

  @BeforeAll
  static void start() throws Exception {
    kafka = new SecureKafka(dir);
    scenario = dir.resolve("scenario.krpl");
    assertThat(
            Kreplay.run("generate", "-o", scenario.toString(), "--rate", "300", "--duration", "1s"))
        .isZero();
  }

  @AfterAll
  static void stop() {
    if (kafka != null) {
      kafka.close();
    }
  }

  enum Mode {
    PLAINTEXT,
    SASL_PLAIN,
    SCRAM_SHA_256,
    SCRAM_SHA_512_FROM_ENVIRONMENT,
    OAUTHBEARER,
    SSL,
    MTLS,
    SASL_SSL_SCRAM
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void replaysRecordsAndMeasures(Mode mode) throws Exception {
    String topic = createTopic();
    Path config = writeConfig(mode, "client-" + mode + ".properties");
    Path report = dir.resolve("report-" + mode + ".json");
    Path recorded = dir.resolve("recorded-" + mode + ".krpl");

    assertThat(
            Kreplay.run(
                "replay",
                "-c",
                config.toString(),
                "-i",
                scenario.toString(),
                "-t",
                topic,
                "--warm-up",
                "100ms",
                "--report",
                report.toString()))
        .as("replay over %s", mode)
        .isZero();
    String json = Files.readString(report);
    long sent = Long.parseLong(json.replaceAll("(?s).*\"messages\": (\\d+),.*", "$1"));
    assertThat(sent).isEqualTo(ScenarioSummary.of(scenario).messages());
    assertThat(json).contains("\"failures\": 0");
    String runId = json.replaceAll("(?s).*\"runId\": \"([^\"]+)\".*", "$1");

    assertThat(
            Kreplay.run("record", "-c", config.toString(), "-t", topic, "-o", recorded.toString()))
        .as("record over %s", mode)
        .isZero();
    assertThat(ScenarioSummary.of(recorded).messages()).isEqualTo(sent);

    assertThat(Kreplay.run("cadence", "-c", config.toString(), "-t", topic, "--run", runId))
        .as("cadence over %s", mode)
        .isZero();
  }

  @Test
  void failsFastWithAWrongPassword() throws Exception {
    String topic = createTopic();
    Path config = dir.resolve("wrong.properties");
    Files.writeString(
        config,
        String.join(
            "\n",
            "bootstrap.servers=" + kafka.saslPlaintext(),
            "security.protocol=SASL_PLAINTEXT",
            "sasl.mechanism=SCRAM-SHA-512",
            jaas("org.apache.kafka.common.security.scram.ScramLoginModule", "wrong")));
    long start = System.nanoTime();
    assertThat(
            Kreplay.run(
                "replay",
                "-c",
                config.toString(),
                "-i",
                scenario.toString(),
                "-t",
                topic,
                "--warm-up",
                "0s"))
        .isNotZero();
    assertThat(System.nanoTime() - start).isLessThan(30_000_000_000L);
  }

  private static String createTopic() throws Exception {
    String topic = "secure-" + UUID.randomUUID();
    try (Admin admin = Admin.create(Map.of("bootstrap.servers", kafka.plaintext()))) {
      admin
          .createTopics(
              List.of(
                  new NewTopic(topic, 2, (short) 1)
                      .configs(Map.of("message.timestamp.type", "LogAppendTime"))))
          .all()
          .get();
    }
    return topic;
  }

  private static Path writeConfig(Mode mode, String name) throws Exception {
    String scram = "org.apache.kafka.common.security.scram.ScramLoginModule";
    String truststore =
        String.join(
            "\n",
            "ssl.truststore.location=" + kafka.certs.resolve("truststore.p12"),
            "ssl.truststore.type=PKCS12",
            "ssl.truststore.password=" + SecureKafka.PASSWORD);
    String lines =
        switch (mode) {
          case PLAINTEXT -> "bootstrap.servers=" + kafka.plaintext();
          case SASL_PLAIN ->
              String.join(
                  "\n",
                  "bootstrap.servers=" + kafka.saslPlaintext(),
                  "security.protocol=SASL_PLAINTEXT",
                  "sasl.mechanism=PLAIN",
                  jaas("org.apache.kafka.common.security.plain.PlainLoginModule", null));
          case SCRAM_SHA_256 ->
              String.join(
                  "\n",
                  "bootstrap.servers=" + kafka.saslPlaintext(),
                  "security.protocol=SASL_PLAINTEXT",
                  "sasl.mechanism=SCRAM-SHA-256",
                  jaas(scram, null));
          case SCRAM_SHA_512_FROM_ENVIRONMENT ->
              // The password comes from an environment variable set by the build, through
              // Kafka's config providers, so it never appears in the file.
              String.join(
                  "\n",
                  "bootstrap.servers=" + kafka.saslPlaintext(),
                  "security.protocol=SASL_PLAINTEXT",
                  "sasl.mechanism=SCRAM-SHA-512",
                  jaas(scram, "${env:KREPLAY_IT_SCRAM_PASSWORD}"));
          case OAUTHBEARER ->
              String.join(
                  "\n",
                  "bootstrap.servers=" + kafka.saslPlaintext(),
                  "security.protocol=SASL_PLAINTEXT",
                  "sasl.mechanism=OAUTHBEARER",
                  "sasl.jaas.config=org.apache.kafka.common.security.oauthbearer."
                      + "OAuthBearerLoginModule required unsecuredLoginStringClaim_sub=\"alice\";");
          case SSL ->
              String.join(
                  "\n", "bootstrap.servers=" + kafka.ssl(), "security.protocol=SSL", truststore);
          case MTLS ->
              String.join(
                  "\n",
                  "bootstrap.servers=" + kafka.mtls(),
                  "security.protocol=SSL",
                  truststore,
                  "ssl.keystore.location=" + kafka.certs.resolve("client.p12"),
                  "ssl.keystore.type=PKCS12",
                  "ssl.keystore.password=" + SecureKafka.PASSWORD,
                  "ssl.key.password=" + SecureKafka.PASSWORD);
          case SASL_SSL_SCRAM ->
              String.join(
                  "\n",
                  "bootstrap.servers=" + kafka.saslSsl(),
                  "security.protocol=SASL_SSL",
                  "sasl.mechanism=SCRAM-SHA-512",
                  jaas(scram, null),
                  truststore);
        };
    Path file = dir.resolve(name);
    Files.writeString(file, lines + "\n");
    return file;
  }

  private static String jaas(String module, String password) {
    return "sasl.jaas.config="
        + module
        + " required username=\""
        + SecureKafka.USER
        + "\" password=\""
        + (password == null ? SecureKafka.USER_SECRET : password)
        + "\";";
  }
}
