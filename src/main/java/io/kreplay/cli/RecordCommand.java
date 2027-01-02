package io.kreplay.cli;

import io.kreplay.record.EndPosition;
import io.kreplay.record.Recorder;
import io.kreplay.record.StartPosition;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.Callable;
import picocli.CommandLine.ArgGroup;
import picocli.CommandLine.Command;
import picocli.CommandLine.Mixin;
import picocli.CommandLine.Option;
import picocli.CommandLine.Spec;

@Command(
    name = "record",
    description =
        "Read one or more topics within a window and write them, sorted by timestamp on one"
            + " timeline, to a scenario.")
public final class RecordCommand implements Callable<Integer> {
  @Mixin OutputOptions format;

  @Spec picocli.CommandLine.Model.CommandSpec spec;

  @Mixin KafkaOptions kafka;

  @Option(
      names = {"-t", "--topic"},
      required = true,
      split = ",",
      paramLabel = "TOPIC",
      description =
          "Source topic. Repeat it, or separate names with commas, to record several topics into"
              + " one scenario on a shared timeline.")
  List<String> topics;

  @Option(
      names = {"-o", "--output"},
      required = true,
      paramLabel = "FILE",
      description = "Scenario file to write. A name ending in .gz is compressed.")
  Path output;

  @Option(
      names = "--from",
      defaultValue = "earliest",
      description = "earliest, latest or an ISO-8601 instant. Default: ${DEFAULT-VALUE}.")
  String from;

  @ArgGroup(exclusive = true)
  EndGroup endGroup = new EndGroup();

  static final class EndGroup {
    @Option(
        names = "--to",
        description = "now (end of each partition when recording starts) or an ISO-8601 instant.")
    String to;

    @Option(
        names = "--for",
        converter = DurationConverter.class,
        description = "Record for this long from now, e.g. 5m. Combine with --from latest.")
    Duration duration;
  }

  @Option(names = "--max-messages", description = "Stop after this many messages.")
  Long maxMessages;

  @Option(
      names = "--sort-memory",
      defaultValue = "256m",
      converter = SizeConverter.class,
      description = "Memory for sorting before spilling to disk. Default: ${DEFAULT-VALUE}.")
  long sortMemory;

  @Option(
      names = "--temp-dir",
      description = "Directory for sort spill files. Default: the system temp directory.")
  Path tempDir;

  @Override
  public Integer call() throws Exception {
    EndPosition end;
    if (endGroup.duration != null) {
      end = new EndPosition.At(Instant.now().plus(endGroup.duration));
    } else {
      end = EndPosition.parse(endGroup.to == null ? "now" : endGroup.to);
    }
    Recorder recorder =
        new Recorder(
            kafka.toProperties(),
            topics,
            StartPosition.parse(from),
            end,
            maxMessages == null ? Long.MAX_VALUE : maxMessages,
            sortMemory,
            tempDir == null ? Path.of(System.getProperty("java.io.tmpdir")) : tempDir);
    try (GracefulShutdown shutdown = new GracefulShutdown(recorder::requestStop)) {
      Recorder.Result result = recorder.record(output);
      if (format.json) {
        spec.commandLine().getOut().println(result.toJson().strip());
        spec.commandLine().getOut().flush();
      }
      return result.messages() == 0 ? ExitCodes.EMPTY : ExitCodes.OK;
    }
  }
}
