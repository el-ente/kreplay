package io.kreplay.cli;

import io.kreplay.scenario.ScenarioSummary;
import java.nio.file.Path;
import java.util.concurrent.Callable;
import picocli.CommandLine.Command;
import picocli.CommandLine.Parameters;
import picocli.CommandLine.Spec;

@Command(name = "inspect", description = "Print statistics about a scenario file.")
public final class InspectCommand implements Callable<Integer> {
  @Spec picocli.CommandLine.Model.CommandSpec spec;

  @Parameters(paramLabel = "FILE", description = "Scenario file.")
  Path input;

  @Override
  public Integer call() throws Exception {
    spec.commandLine().getOut().println(ScenarioSummary.of(input).toText());
    return ExitCodes.OK;
  }
}
