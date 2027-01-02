package io.kreplay.cli;

import io.kreplay.kafka.KafkaRecordSender;
import io.kreplay.replay.NoopSender;
import io.kreplay.replay.RecordSender;
import io.kreplay.replay.ReplayOptions;
import io.kreplay.replay.ReplayReport;
import io.kreplay.replay.Replayer;
import io.kreplay.replay.TopicRouting;
import io.kreplay.scenario.ScenarioReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine.Command;
import picocli.CommandLine.Mixin;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;
import picocli.CommandLine.Spec;

@Command(
    name = "replay",
    description =
        "Publish a scenario to Kafka, preserving the original gaps between messages, across every"
            + " topic it holds.")
public final class ReplayCommand implements Callable<Integer> {
  @Mixin OutputOptions format;

  @Spec picocli.CommandLine.Model.CommandSpec spec;

  private static final Logger log = LoggerFactory.getLogger(ReplayCommand.class);

  @Mixin KafkaOptions kafka;

  @Option(
      names = {"-i", "--input"},
      required = true,
      paramLabel = "FILE",
      description = "Scenario file to replay.")
  Path input;

  @Option(
      names = {"-t", "--topic"},
      description =
          "Target topic of a single-topic scenario. A scenario with several topics needs"
              + " --topic-map or --keep-topic-names instead. Not needed with --dry-run.")
  String topic;

  @Option(
      names = "--topic-map",
      split = ",",
      paramLabel = "SRC=DST",
      description =
          "Publish the records recorded from topic SRC to topic DST. Repeat it, or separate pairs"
              + " with commas, for each topic of the scenario. Every topic of the scenario needs a"
              + " target.")
  Map<String, String> topicMap = new LinkedHashMap<>();

  @Option(
      names = "--keep-topic-names",
      description =
          "Publish each topic the map does not name to a topic with its recorded name. Those are"
              + " usually the production topics it was recorded from: use it only against another"
              + " cluster.")
  boolean keepTopicNames;

  @Option(
      names = "--dry-run",
      description =
          "Run the scheduler without publishing anything, to measure timing precision on this"
              + " machine without a broker.")
  boolean dryRun;

  @Option(
      names = {"-s", "--speed"},
      defaultValue = "1",
      description = "Speed factor: 1 is real time, 2 twice as fast. Default: ${DEFAULT-VALUE}.")
  double speed;

  @Option(
      names = "--partitioning",
      defaultValue = "KEY",
      description =
          "KEY (hash the original key) or ORIGINAL (same partition number). Default: ${DEFAULT-VALUE}.")
  KafkaRecordSender.Partitioning partitioning;

  @Option(
      names = "--timestamps",
      defaultValue = "REPLAY",
      description =
          "REPLAY (stamp with send time) or ORIGINAL (keep recorded). Default: ${DEFAULT-VALUE}.")
  KafkaRecordSender.TimestampMode timestamps;

  @Option(
      names = "--timing-headers",
      negatable = true,
      defaultValue = "true",
      fallbackValue = "true",
      description =
          "Add headers with the send time ("
              + KafkaRecordSender.SEND_TIME_HEADER
              + "), the scheduled time ("
              + KafkaRecordSender.SCHEDULED_TIME_HEADER
              + "), both in epoch microseconds, and the run id ("
              + KafkaRecordSender.RUN_HEADER
              + "). The cadence command needs them. Default: ${DEFAULT-VALUE}.")
  boolean timingHeaders;

  @Option(
      names = "--spread-within-ms",
      description = "Spread messages sharing a timestamp evenly across that millisecond.")
  boolean spreadWithinMillisecond;

  @Option(
      names = "--spin-threshold",
      defaultValue = "200us",
      converter = DurationConverter.class,
      description =
          "Busy-spin this long before each send instead of parking. Default: ${DEFAULT-VALUE}.")
  Duration spinThreshold;

  @Option(
      names = "--warm-up",
      defaultValue = "2s",
      converter = DurationConverter.class,
      description = "Exercise the scheduler this long before starting. Default: ${DEFAULT-VALUE}.")
  Duration warmUp;

  @Option(
      names = "--warm-up-topic",
      description =
          "Send throwaway messages to this topic before the run, so the producer's first slow"
              + " sends stay out of the measurement. Never use the target topic.")
  String warmUpTopic;

  @Option(
      names = "--warm-up-messages",
      defaultValue = "2000",
      description = "Messages to send to --warm-up-topic. Default: ${DEFAULT-VALUE}.")
  int warmUpMessages;

  @Option(
      names = "--prefetch-memory",
      defaultValue = "64m",
      converter = SizeConverter.class,
      description =
          "Memory for decoded messages kept ready ahead of the scheduler. Bounded in bytes, so"
              + " large messages cannot exhaust the heap. Default: ${DEFAULT-VALUE}.")
  long prefetchMemory;

  @Option(
      names = "--report-interval",
      defaultValue = "0s",
      converter = DurationConverter.class,
      description =
          "Also summarize lag per window of this length, e.g. 5m, to see whether precision"
              + " changes over a long run. 0s turns it off. Default: ${DEFAULT-VALUE}.")
  Duration reportInterval;

  @Option(
      names = "--report",
      paramLabel = "FILE",
      description = "Also write the replay report as JSON to this file.")
  Path report;

  /** The target of each scenario topic, or {@code null} for a dry run. */
  private List<String> resolveTargets() throws IOException {
    if (dryRun) {
      return null;
    }
    List<String> sources;
    try (ScenarioReader reader = new ScenarioReader(input)) {
      sources = reader.header().topicNames();
    }
    if (topic == null && topicMap.isEmpty() && !keepTopicNames && sources.size() == 1) {
      throw new ParameterException(
          spec.commandLine(), "--topic is required unless --dry-run is set");
    }
    List<String> targets;
    try {
      targets = TopicRouting.resolve(sources, topic, topicMap, keepTopicNames);
    } catch (IllegalArgumentException e) {
      throw new ParameterException(spec.commandLine(), e.getMessage(), e);
    }
    if (warmUpTopic != null && targets.contains(warmUpTopic)) {
      throw new ParameterException(
          spec.commandLine(), "--warm-up-topic must differ from every target topic");
    }
    Set<String> shared = TopicRouting.sharedTargets(targets);
    if (!shared.isEmpty()) {
      log.warn(
          "Several source topics are replayed into {}; their records will be mixed there", shared);
    }
    for (int i = 0; i < sources.size(); i++) {
      log.info("Replaying {} into {}", sources.get(i), targets.get(i));
    }
    return targets;
  }

  private RecordSender createSender(List<String> targets) throws IOException {
    if (targets == null) {
      return new NoopSender();
    }
    return new KafkaRecordSender(
        kafka.toProperties(),
        targets,
        partitioning,
        timestamps,
        timingHeaders,
        UUID.randomUUID().toString(),
        warmUpTopic,
        warmUpMessages);
  }

  @Override
  public Integer call() throws Exception {
    ReplayOptions options =
        new ReplayOptions(
            speed,
            spreadWithinMillisecond,
            spinThreshold.toNanos(),
            warmUp,
            prefetchMemory,
            reportInterval);
    List<String> targets = resolveTargets();
    Replayer replayer = new Replayer(options);
    ReplayReport result;
    try (GracefulShutdown shutdown = new GracefulShutdown(replayer::requestStop);
        RecordSender sender = createSender(targets)) {
      result = replayer.replay(input, sender);
    }
    log.info("{}", result.toText());
    if (format.json) {
      spec.commandLine().getOut().println(result.toJson().strip());
      spec.commandLine().getOut().flush();
    }
    if (report != null) {
      Path parent = report.toAbsolutePath().getParent();
      Files.createDirectories(parent);
      Files.writeString(report, result.toJson(), StandardCharsets.UTF_8);
      log.info("Wrote report to {}", report);
    }
    return result.failures() > 0 ? ExitCodes.SEND_FAILURES : ExitCodes.OK;
  }
}
