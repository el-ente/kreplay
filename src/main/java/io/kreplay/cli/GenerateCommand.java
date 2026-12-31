package io.kreplay.cli;

import io.kreplay.generate.SyntheticScenario;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.Callable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine.Command;
import picocli.CommandLine.Mixin;
import picocli.CommandLine.Option;
import picocli.CommandLine.Spec;

@Command(
    name = "generate",
    description = "Write a synthetic scenario with a known rate and optional bursts.")
public final class GenerateCommand implements Callable<Integer> {
  @Mixin OutputOptions format;

  @Spec picocli.CommandLine.Model.CommandSpec spec;

  private static final Logger log = LoggerFactory.getLogger(GenerateCommand.class);

  @Option(
      names = {"-o", "--output"},
      required = true,
      paramLabel = "FILE")
  Path output;

  @Option(names = "--rate", required = true, description = "Base rate in messages per second.")
  double rate;

  @Option(
      names = "--duration",
      required = true,
      converter = DurationConverter.class,
      description = "Scenario length, e.g. 30s.")
  Duration duration;

  @Option(names = "--burst-rate", defaultValue = "0", description = "Rate during bursts.")
  double burstRate;

  @Option(
      names = "--burst-every",
      defaultValue = "0s",
      converter = DurationConverter.class,
      description = "Time between burst starts. 0s disables bursts.")
  Duration burstEvery;

  @Option(
      names = "--burst-length",
      defaultValue = "0s",
      converter = DurationConverter.class,
      description = "Length of each burst.")
  Duration burstLength;

  @Option(names = "--value-size", defaultValue = "200", description = "Bytes per value.")
  int valueSize;

  @Option(names = "--keys", defaultValue = "1000", description = "Distinct keys.")
  int keys;

  @Option(names = "--partitions", defaultValue = "1", description = "Source partitions.")
  int partitions;

  @Option(names = "--seed", defaultValue = "42", description = "Random seed.")
  long seed;

  @Override
  public Integer call() throws Exception {
    long count =
        SyntheticScenario.generate(
            new SyntheticScenario.Options(
                rate,
                duration,
                burstRate,
                burstEvery,
                burstLength,
                valueSize,
                keys,
                partitions,
                seed),
            output);
    log.info("Wrote {} messages to {}", count, output);
    if (format.json) {
      spec.commandLine()
          .getOut()
          .printf(
              "{\"output\": %s, \"messages\": %d}%n",
              io.kreplay.util.Json.quote(output.toString()), count);
    }
    return count == 0 ? ExitCodes.EMPTY : ExitCodes.OK;
  }
}
