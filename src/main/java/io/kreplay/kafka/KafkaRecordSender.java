package io.kreplay.kafka;

import io.kreplay.replay.RecordSender;
import io.kreplay.scenario.ScenarioRecord;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.locks.LockSupport;
import java.util.function.LongConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Publishes replayed records to Kafka with one asynchronous producer. Each record goes to the
 * target topic of its scenario topic, so several topics share one producer and one timeline.
 */
public final class KafkaRecordSender implements RecordSender {
  /** Header marking warm-up messages, so consumers of the warm-up topic can tell them apart. */
  public static final String WARM_UP_HEADER = "kreplay-warm-up";

  /** Header carrying the send time, in epoch microseconds, as an 8-byte big-endian long. */
  public static final String SEND_TIME_HEADER = "kreplay-send-time-us";

  /**
   * Header carrying the time the record was scheduled for, in epoch microseconds, as an 8-byte
   * big-endian long. Comparing it with the broker's append time measures arrival cadence.
   */
  public static final String SCHEDULED_TIME_HEADER = "kreplay-scheduled-us";

  /** Header carrying the run identifier as UTF-8, to tell replays into one topic apart. */
  public static final String RUN_HEADER = "kreplay-run";

  private static final Logger log = LoggerFactory.getLogger(KafkaRecordSender.class);
  private static final int MAX_LOGGED_FAILURES = 10;
  private static final long WARM_UP_PAUSE_NANOS = 50_000;

  /** How the target partition is chosen. */
  public enum Partitioning {
    /** Let the producer's partitioner hash the original key. */
    KEY,
    /** Send to the same partition number the record was recorded from. */
    ORIGINAL
  }

  /** Which timestamp the replayed record carries. */
  public enum TimestampMode {
    /** The producer stamps the record with the replay time. */
    REPLAY,
    /** The record keeps its recorded timestamp. */
    ORIGINAL
  }

  private final KafkaProducer<byte[], byte[]> producer;
  private final String[] targets;
  private final Partitioning partitioning;
  private final TimestampMode timestampMode;
  private final boolean timingHeaders;
  private final String runId;
  private final byte[] runIdBytes;
  private volatile LongConsumer ackListener = nanos -> {};
  private volatile Throwable fatalError;
  private final String warmUpTopic;
  private final int warmUpMessages;
  private final AtomicLong failures = new AtomicLong();
  private final AtomicLongArray failuresByTopic;
  private int[] partitionCounts;
  private long epochMicrosAtBase;
  private long nanoBase;

  /** A sender for a single-topic scenario. */
  public KafkaRecordSender(
      Properties producerProperties,
      String topic,
      Partitioning partitioning,
      TimestampMode timestampMode,
      boolean timingHeaders,
      String runId,
      String warmUpTopic,
      int warmUpMessages) {
    this(
        producerProperties,
        List.of(Objects.requireNonNull(topic, "topic")),
        partitioning,
        timestampMode,
        timingHeaders,
        runId,
        warmUpTopic,
        warmUpMessages);
  }

  /**
   * @param targets the topic each scenario topic is published to, indexed like the scenario
   *     header's topics (see {@link io.kreplay.replay.TopicRouting})
   */
  public KafkaRecordSender(
      Properties producerProperties,
      List<String> targets,
      Partitioning partitioning,
      TimestampMode timestampMode,
      boolean timingHeaders,
      String runId,
      String warmUpTopic,
      int warmUpMessages) {
    if (warmUpMessages < 0) {
      throw new IllegalArgumentException("warmUpMessages must not be negative");
    }
    this.warmUpTopic = warmUpTopic;
    this.warmUpMessages = warmUpMessages;
    if (targets.isEmpty()) {
      throw new IllegalArgumentException("At least one target topic is required");
    }
    this.targets = targets.toArray(String[]::new);
    for (String target : this.targets) {
      Objects.requireNonNull(target, "target topic");
      if (target.equals(warmUpTopic)) {
        throw new IllegalArgumentException("The warm-up topic must differ from every target topic");
      }
    }
    this.failuresByTopic = new AtomicLongArray(this.targets.length);
    this.partitioning = Objects.requireNonNull(partitioning, "partitioning");
    this.timestampMode = Objects.requireNonNull(timestampMode, "timestampMode");
    this.timingHeaders = timingHeaders;
    this.runId = Objects.requireNonNull(runId, "runId");
    this.runIdBytes = runId.getBytes(StandardCharsets.UTF_8);
    this.producer = new KafkaProducer<>(withDefaults(producerProperties));
  }

  /**
   * Applies replay-friendly defaults that the user did not set: no batching delay, so the producer
   * never holds a record back waiting for a batch to fill.
   */
  static Properties withDefaults(Properties userProperties) {
    Properties props = new Properties();
    props.put(ProducerConfig.LINGER_MS_CONFIG, "0");
    props.put(ProducerConfig.CLIENT_ID_CONFIG, "kreplay-replay");
    props.putAll(userProperties);
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    return props;
  }

  @Override
  public void prepare() {
    Map<String, Integer> counts = new HashMap<>();
    int[] byTopic = new int[targets.length];
    for (int i = 0; i < targets.length; i++) {
      String target = targets[i];
      Integer count = counts.get(target);
      if (count == null) {
        List<PartitionInfo> partitions = producer.partitionsFor(target);
        if (partitions == null || partitions.isEmpty()) {
          throw new IllegalStateException("Topic " + target + " has no partitions");
        }
        count = partitions.size();
        counts.put(target, count);
        log.info("Target topic {} has {} partitions", target, count);
      }
      byTopic[i] = count;
    }
    partitionCounts = byTopic;
    warmUp();
    Instant now = Instant.now();
    nanoBase = System.nanoTime();
    epochMicrosAtBase = ChronoUnit.MICROS.between(Instant.EPOCH, now);
  }

  /**
   * The first sends through a fresh producer are slow (class loading, JIT, buffer allocation),
   * which would show up as lag at the start of the run. Sending throwaway messages to a separate
   * topic first moves that cost out of the timed run.
   */
  private void warmUp() {
    if (warmUpTopic == null || warmUpMessages == 0) {
      return;
    }
    log.info("Sending {} warm-up messages to {}", warmUpMessages, warmUpTopic);
    RecordHeaders headers = new RecordHeaders();
    headers.add(WARM_UP_HEADER, new byte[] {1});
    byte[] value = new byte[64];
    AtomicLong warmUpFailures = new AtomicLong();
    for (int i = 0; i < warmUpMessages; i++) {
      producer.send(
          new ProducerRecord<>(warmUpTopic, null, null, null, value, headers),
          (metadata, exception) -> {
            if (exception != null && warmUpFailures.getAndIncrement() == 0) {
              log.warn("Warm-up send to {} failed: {}", warmUpTopic, exception.toString());
            }
          });
      LockSupport.parkNanos(WARM_UP_PAUSE_NANOS);
    }
    producer.flush();
  }

  @Override
  public void onAck(LongConsumer ackNanos) {
    this.ackListener = Objects.requireNonNull(ackNanos, "ackNanos");
  }

  @Override
  public String runId() {
    return runId;
  }

  private long toEpochMicros(long nanos) {
    return epochMicrosAtBase + Math.floorDiv(nanos - nanoBase, 1_000);
  }

  private static byte[] longBytes(long value) {
    return ByteBuffer.allocate(Long.BYTES).putLong(value).array();
  }

  @Override
  public void send(ScenarioRecord record, long scheduledNanos, long sendNanos) {
    int topicIndex = record.topicIndex();
    if (topicIndex >= targets.length) {
      recordFailure(
          new IllegalStateException(
              "Record refers to scenario topic "
                  + topicIndex
                  + " but only "
                  + targets.length
                  + " targets are configured"),
          0);
      return;
    }
    String topic = targets[topicIndex];
    Integer partition = null;
    if (partitioning == Partitioning.ORIGINAL) {
      int partitionCount = partitionCounts[topicIndex];
      if (record.partition() >= partitionCount) {
        recordFailure(
            new IllegalStateException(
                "Recorded partition "
                    + record.partition()
                    + " does not exist in "
                    + topic
                    + " ("
                    + partitionCount
                    + " partitions)"),
            topicIndex);
        return;
      }
      partition = record.partition();
    }
    RecordHeaders headers = new RecordHeaders();
    for (ScenarioRecord.Header header : record.headers()) {
      headers.add(header.key(), header.value());
    }
    if (timingHeaders) {
      headers.add(SEND_TIME_HEADER, longBytes(toEpochMicros(sendNanos)));
      headers.add(SCHEDULED_TIME_HEADER, longBytes(toEpochMicros(scheduledNanos)));
      headers.add(RUN_HEADER, runIdBytes);
    }
    Long timestamp = timestampMode == TimestampMode.ORIGINAL ? record.timestamp() : null;
    producer.send(
        new ProducerRecord<>(topic, partition, timestamp, record.key(), record.value(), headers),
        (metadata, exception) -> onCompletion(exception, sendNanos, topicIndex));
  }

  private void onCompletion(Exception exception, long sendNanos, int topicIndex) {
    if (exception != null) {
      recordFailure(exception, topicIndex);
    } else {
      ackListener.accept(System.nanoTime() - sendNanos);
    }
  }

  @Override
  public Throwable fatalError() {
    return fatalError;
  }

  /** Errors that no retry can fix; continuing would only count more failures. */
  static boolean isFatal(Throwable exception) {
    return exception instanceof AuthenticationException
        || exception instanceof AuthorizationException
        || exception instanceof ProducerFencedException
        || exception instanceof UnsupportedVersionException
        || exception instanceof InvalidTopicException;
  }

  private void recordFailure(Exception exception, int topicIndex) {
    if (fatalError == null && isFatal(exception)) {
      fatalError = exception;
    }
    failuresByTopic.incrementAndGet(Math.min(topicIndex, targets.length - 1));
    long n = failures.incrementAndGet();
    if (n <= MAX_LOGGED_FAILURES) {
      log.error(
          "Send to {} failed: {}",
          targets[Math.min(topicIndex, targets.length - 1)],
          exception.toString());
    } else if (n == MAX_LOGGED_FAILURES + 1) {
      log.error("Further send failures are counted but not logged");
    }
  }

  @Override
  public void flush() {
    producer.flush();
  }

  @Override
  public long failures() {
    return failures.get();
  }

  @Override
  public long failures(int topicIndex) {
    return topicIndex < targets.length ? failuresByTopic.get(topicIndex) : 0;
  }

  @Override
  public String target(int topicIndex) {
    return topicIndex < targets.length ? targets[topicIndex] : null;
  }

  @Override
  public void close() {
    producer.close(Duration.ofSeconds(30));
  }
}
