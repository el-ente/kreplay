package io.kreplay.cli;

import io.kreplay.cadence.CadenceAnalyzer;
import io.kreplay.cadence.CadenceReport;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.Callable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine.Command;
import picocli.CommandLine.Mixin;
import picocli.CommandLine.Option;
import picocli.CommandLine.Spec;

@Command(
    name = "cadence",
    description =
        "Read a topic that kreplay replayed into and measure how closely records arrived on their"
            + " schedule. The topic should use message.timestamp.type=LogAppendTime.")
public final class CadenceCommand implements Callable<Integer> {
  @Mixin OutputOptions format;

  @Spec picocli.CommandLine.Model.CommandSpec spec;

  private static final Logger log = LoggerFactory.getLogger(CadenceCommand.class);

  @Mixin KafkaOptions kafka;

  @Option(
      names = {"-t", "--topic"},
      required = true,
      description = "Topic the replay wrote to.")
  String topic;

  @Option(
      names = "--run",
      description = "Only measure this replay run (its id is in the replay report).")
  String runId;

  @Option(names = "--report", paramLabel = "FILE", description = "Also write the report as JSON.")
  Path report;

  @Override
  public Integer call() throws Exception {
    CadenceReport result = new CadenceAnalyzer(kafka.toProperties(), topic, runId).analyze();
    log.info("{}", result.toText());
    if (format.json) {
      spec.commandLine().getOut().println(result.toJson().strip());
      spec.commandLine().getOut().flush();
    }
    if (report != null) {
      Files.createDirectories(report.toAbsolutePath().getParent());
      Files.writeString(report, result.toJson(), StandardCharsets.UTF_8);
      log.info("Wrote report to {}", report);
    }
    return result.result().messages() == 0 ? ExitCodes.EMPTY : ExitCodes.OK;
  }
}
