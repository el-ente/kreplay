package io.kreplay;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.MountableFile;

/**
 * A single Kafka broker exposing one listener per security setup, for integration tests: PLAINTEXT,
 * SASL_PLAINTEXT (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 and unsecured OAUTHBEARER), SSL with server
 * authentication, SSL with client certificates (mTLS) and SASL_SSL (SCRAM-SHA-512). Certificates
 * are generated with keytool for each test run.
 */
final class SecureKafka implements AutoCloseable {
  static final String PASSWORD = "changeit";
  static final String USER = "alice";
  static final String USER_SECRET = "alice-secret";

  private static final int PLAINTEXT = 9092;
  private static final int SASL_PLAINTEXT = 9093;
  private static final int SSL = 9094;
  private static final int MTLS = 9095;
  private static final int SASL_SSL = 9096;
  private static final String CERTS = "/etc/kafka/test-certs/";

  final Path certs;
  private final GenericContainer<?> container;

  @SuppressWarnings("resource")
  SecureKafka(Path workDir) throws Exception {
    this.certs = Files.createDirectories(workDir.resolve("certs"));
    generateCertificates(certs);
    container =
        new GenericContainer<>("apache/kafka:3.9.1")
            .withExposedPorts(PLAINTEXT, SASL_PLAINTEXT, SSL, MTLS, SASL_SSL)
            .withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint("sh"))
            .withCommand(
                "-c",
                "echo waiting-for-config; while [ ! -f /tmp/start.sh ]; do sleep 0.1; done;"
                    + " sh /tmp/start.sh")
            .waitingFor(Wait.forLogMessage(".*waiting-for-config.*", 1));
    container.start();
    for (String file : List.of("broker.p12", "truststore.p12")) {
      container.copyFileToContainer(MountableFile.forHostPath(certs.resolve(file)), CERTS + file);
    }
    container.copyFileToContainer(
        Transferable.of(serverProperties(), 0644), "/tmp/server.properties");
    container.copyFileToContainer(Transferable.of(startScript(), 0755), "/tmp/start.sh");
    Wait.forLogMessage(".*Kafka Server started.*", 1).waitUntilReady(container);
  }

  String plaintext() {
    return address(PLAINTEXT);
  }

  String saslPlaintext() {
    return address(SASL_PLAINTEXT);
  }

  String ssl() {
    return address(SSL);
  }

  String mtls() {
    return address(MTLS);
  }

  String saslSsl() {
    return address(SASL_SSL);
  }

  private String address(int port) {
    return container.getHost() + ":" + container.getMappedPort(port);
  }

  private String serverProperties() {
    String host = container.getHost();
    String jaas = "org.apache.kafka.common.security.";
    return String.join(
        "\n",
        "process.roles=broker,controller",
        "node.id=1",
        "controller.quorum.voters=1@localhost:9099",
        "controller.listener.names=CONTROLLER",
        "listeners=PLAINTEXT://:9092,SASL_PLAINTEXT://:9093,SSL://:9094,MTLS://:9095,"
            + "SASL_SSL://:9096,CONTROLLER://:9099",
        "advertised.listeners="
            + String.join(
                ",",
                "PLAINTEXT://" + host + ":" + container.getMappedPort(PLAINTEXT),
                "SASL_PLAINTEXT://" + host + ":" + container.getMappedPort(SASL_PLAINTEXT),
                "SSL://" + host + ":" + container.getMappedPort(SSL),
                "MTLS://" + host + ":" + container.getMappedPort(MTLS),
                "SASL_SSL://" + host + ":" + container.getMappedPort(SASL_SSL)),
        "listener.security.protocol.map=PLAINTEXT:PLAINTEXT,SASL_PLAINTEXT:SASL_PLAINTEXT,"
            + "SSL:SSL,MTLS:SSL,SASL_SSL:SASL_SSL,CONTROLLER:PLAINTEXT",
        "inter.broker.listener.name=PLAINTEXT",
        "log.dirs=/tmp/kraft-logs",
        "offsets.topic.replication.factor=1",
        "transaction.state.log.replication.factor=1",
        "transaction.state.log.min.isr=1",
        "group.initial.rebalance.delay.ms=0",
        "listener.name.sasl_plaintext.sasl.enabled.mechanisms="
            + "PLAIN,SCRAM-SHA-256,SCRAM-SHA-512,OAUTHBEARER",
        "listener.name.sasl_plaintext.plain.sasl.jaas.config="
            + jaas
            + "plain.PlainLoginModule required user_"
            + USER
            + "=\\\""
            + USER_SECRET
            + "\\\";",
        "listener.name.sasl_plaintext.scram-sha-256.sasl.jaas.config="
            + jaas
            + "scram.ScramLoginModule required;",
        "listener.name.sasl_plaintext.scram-sha-512.sasl.jaas.config="
            + jaas
            + "scram.ScramLoginModule required;",
        "listener.name.sasl_plaintext.oauthbearer.sasl.jaas.config="
            + jaas
            + "oauthbearer.OAuthBearerLoginModule required unsecuredLoginStringClaim_sub=\\\"broker\\\";",
        "listener.name.sasl_ssl.sasl.enabled.mechanisms=SCRAM-SHA-512",
        "listener.name.sasl_ssl.scram-sha-512.sasl.jaas.config="
            + jaas
            + "scram.ScramLoginModule required;",
        "ssl.keystore.location=" + CERTS + "broker.p12",
        "ssl.keystore.type=PKCS12",
        "ssl.keystore.password=" + PASSWORD,
        "ssl.key.password=" + PASSWORD,
        "ssl.truststore.location=" + CERTS + "truststore.p12",
        "ssl.truststore.type=PKCS12",
        "ssl.truststore.password=" + PASSWORD,
        "listener.name.mtls.ssl.client.auth=required",
        "");
  }

  private static String startScript() {
    String scram = "=[name=" + USER + ",password=" + USER_SECRET + "]";
    return String.join(
        "\n",
        "set -e",
        "/opt/kafka/bin/kafka-storage.sh format -c /tmp/server.properties"
            + " -t $(/opt/kafka/bin/kafka-storage.sh random-uuid)"
            + " --add-scram 'SCRAM-SHA-256"
            + scram
            + "'"
            + " --add-scram 'SCRAM-SHA-512"
            + scram
            + "'",
        "exec /opt/kafka/bin/kafka-server-start.sh /tmp/server.properties",
        "");
  }

  /** CA, broker and client keystores, and a truststore with the CA, all PKCS12. */
  private static void generateCertificates(Path dir) throws IOException, InterruptedException {
    keytool(
        dir,
        "-genkeypair",
        "-alias",
        "ca",
        "-keyalg",
        "RSA",
        "-keysize",
        "2048",
        "-dname",
        "CN=kreplay-test-ca",
        "-ext",
        "bc:c",
        "-validity",
        "30",
        "-keystore",
        "ca.p12",
        "-storetype",
        "PKCS12",
        "-storepass",
        PASSWORD);
    keytool(
        dir,
        "-exportcert",
        "-alias",
        "ca",
        "-keystore",
        "ca.p12",
        "-storepass",
        PASSWORD,
        "-rfc",
        "-file",
        "ca.pem");
    keytool(
        dir,
        "-importcert",
        "-noprompt",
        "-alias",
        "ca",
        "-file",
        "ca.pem",
        "-keystore",
        "truststore.p12",
        "-storetype",
        "PKCS12",
        "-storepass",
        PASSWORD);
    for (String name : List.of("broker", "client")) {
      String store = name + ".p12";
      keytool(
          dir,
          "-genkeypair",
          "-alias",
          name,
          "-keyalg",
          "RSA",
          "-keysize",
          "2048",
          "-dname",
          "CN=" + name,
          "-validity",
          "30",
          "-keystore",
          store,
          "-storetype",
          "PKCS12",
          "-storepass",
          PASSWORD,
          "-keypass",
          PASSWORD);
      keytool(
          dir,
          "-certreq",
          "-alias",
          name,
          "-keystore",
          store,
          "-storepass",
          PASSWORD,
          "-file",
          name + ".csr");
      keytool(
          dir,
          "-gencert",
          "-alias",
          "ca",
          "-keystore",
          "ca.p12",
          "-storepass",
          PASSWORD,
          "-infile",
          name + ".csr",
          "-outfile",
          name + ".pem",
          "-rfc",
          "-validity",
          "30",
          "-ext",
          "SAN=dns:localhost,ip:127.0.0.1");
      keytool(
          dir,
          "-importcert",
          "-noprompt",
          "-alias",
          "ca",
          "-file",
          "ca.pem",
          "-keystore",
          store,
          "-storepass",
          PASSWORD);
      keytool(
          dir,
          "-importcert",
          "-alias",
          name,
          "-file",
          name + ".pem",
          "-keystore",
          store,
          "-storepass",
          PASSWORD,
          "-keypass",
          PASSWORD);
    }
  }

  private static void keytool(Path dir, String... args) throws IOException, InterruptedException {
    List<String> command = new ArrayList<>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString());
    command.addAll(List.of(args));
    Process process =
        new ProcessBuilder(command).directory(dir.toFile()).redirectErrorStream(true).start();
    String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    if (!process.waitFor(60, TimeUnit.SECONDS) || process.exitValue() != 0) {
      throw new IOException("keytool " + String.join(" ", args) + " failed:\n" + output);
    }
  }

  @Override
  public void close() {
    container.stop();
  }
}
