package io.kreplay.bench;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

/**
 * Benchmark helper: pipes public Binance market data from a WebSocket into a Kafka topic, so the
 * topic carries real, bursty traffic that kreplay can record and replay.
 *
 * <p>Each WebSocket message becomes one Kafka record: the key is the trading symbol and the value
 * is the raw JSON. The producer stamps records on arrival (CreateTime), so the topic keeps the
 * cadence in which the messages reached this machine.
 */
@Command(
    name = "binance-feed",
    mixinStandardHelpOptions = true,
    description = "Pipe Binance market data streams into a Kafka topic.")
public final class BinanceFeed implements java.util.concurrent.Callable<Integer> {
  private static final Logger log = LoggerFactory.getLogger(BinanceFeed.class);
  private static final Pattern SYMBOL = Pattern.compile("\"s\":\"([A-Z0-9]+)\"");

  @Option(
      names = "--url",
      description =
          "Combined-stream WebSocket endpoint, without the query. Repeatable; tried in order until"
              + " one connects.",
      defaultValue = "wss://data-stream.binance.vision/stream")
  List<String> urls;

  @Option(
      names = "--streams",
      split = ",",
      defaultValue =
          "btcusdt@trade,ethusdt@trade,solusdt@trade,bnbusdt@trade,xrpusdt@trade,dogeusdt@trade",
      description = "Streams to subscribe to. Default: ${DEFAULT-VALUE}.")
  List<String> streams;

  @Option(
      names = {"-b", "--bootstrap-servers"},
      required = true)
  String bootstrapServers;

  @Option(
      names = {"-t", "--topic"},
      required = true)
  String topic;

  @Option(
      names = "--duration",
      defaultValue = "PT5M",
      description = "How long to capture, ISO-8601. Default: ${DEFAULT-VALUE}.")
  Duration duration;

  public static void main(String[] args) {
    System.exit(new CommandLine(new BinanceFeed()).execute(args));
  }

  @Override
  public Integer call() throws Exception {
    Properties props = new Properties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    props.put(ProducerConfig.LINGER_MS_CONFIG, "0");
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(15)).build();
    Instant end = Instant.now().plus(duration);
    AtomicLong forwarded = new AtomicLong();
    AtomicLong failed = new AtomicLong();

    try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props)) {
      String url = connectableUrl(http, producer, forwarded, failed);
      if (url == null) {
        log.error("Could not connect to any of {}", urls);
        return 1;
      }
      long lastReport = System.nanoTime();
      while (Instant.now().isBefore(end)) {
        Listener listener = new Listener(producer, forwarded, failed);
        WebSocket socket;
        try {
          socket = open(http, url, listener);
        } catch (Exception e) {
          log.warn("Reconnect to {} failed: {}; retrying", url, e.toString());
          Thread.sleep(1_000);
          continue;
        }
        while (Instant.now().isBefore(end) && !listener.closed.isDone()) {
          Thread.sleep(200);
          if (System.nanoTime() - lastReport > TimeUnit.SECONDS.toNanos(30)) {
            log.info("Forwarded {} messages so far", forwarded.get());
            lastReport = System.nanoTime();
          }
        }
        if (!listener.closed.isDone()) {
          socket.sendClose(WebSocket.NORMAL_CLOSURE, "done").exceptionally(e -> null);
          socket.abort();
        } else if (Instant.now().isBefore(end)) {
          log.warn("Connection closed early; reconnecting");
        }
      }
      producer.flush();
    }
    log.info("Forwarded {} messages to {} ({} failed)", forwarded.get(), topic, failed.get());
    return forwarded.get() > 0 && failed.get() == 0 ? 0 : 1;
  }

  private String connectableUrl(
      HttpClient http,
      KafkaProducer<byte[], byte[]> producer,
      AtomicLong forwarded,
      AtomicLong failed) {
    for (String url : urls) {
      try {
        Listener probe = new Listener(producer, forwarded, failed);
        WebSocket socket = open(http, url, probe);
        socket.abort();
        log.info("Using {}", url);
        return url;
      } catch (Exception e) {
        log.warn("Cannot use {}: {}", url, e.toString());
      }
    }
    return null;
  }

  private WebSocket open(HttpClient http, String url, Listener listener) throws Exception {
    URI uri = URI.create(url + "?streams=" + String.join("/", streams));
    return http.newWebSocketBuilder()
        .connectTimeout(Duration.ofSeconds(15))
        .buildAsync(uri, listener)
        .get(20, TimeUnit.SECONDS);
  }

  private final class Listener implements WebSocket.Listener {
    private final KafkaProducer<byte[], byte[]> producer;
    private final AtomicLong forwarded;
    private final AtomicLong failed;
    private final StringBuilder partial = new StringBuilder();
    final CompletableFuture<Void> closed = new CompletableFuture<>();

    Listener(KafkaProducer<byte[], byte[]> producer, AtomicLong forwarded, AtomicLong failed) {
      this.producer = producer;
      this.forwarded = forwarded;
      this.failed = failed;
    }

    @Override
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
      partial.append(data);
      if (last) {
        String message = partial.toString();
        partial.setLength(0);
        Matcher m = SYMBOL.matcher(message);
        byte[] key = m.find() ? m.group(1).getBytes(StandardCharsets.UTF_8) : null;
        producer.send(
            new ProducerRecord<>(topic, key, message.getBytes(StandardCharsets.UTF_8)),
            (metadata, exception) -> {
              if (exception != null) {
                failed.incrementAndGet();
              }
            });
        forwarded.incrementAndGet();
      }
      webSocket.request(1);
      return null;
    }

    @Override
    public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
      log.info("WebSocket closed: {} {}", statusCode, reason);
      closed.complete(null);
      return null;
    }

    @Override
    public void onError(WebSocket webSocket, Throwable error) {
      log.warn("WebSocket error: {}", error.toString());
      closed.complete(null);
    }
  }
}
