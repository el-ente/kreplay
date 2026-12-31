package io.kreplay.cli;

import picocli.CommandLine.Option;

/** Output format shared by every command. */
public final class OutputOptions {
  @Option(
      names = "--json",
      description =
          "Print the result as a single JSON object on standard output, for scripts and agents."
              + " Logs always go to standard error.")
  boolean json;
}
