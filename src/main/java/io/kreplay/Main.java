package io.kreplay;

import io.kreplay.cli.CadenceCommand;
import io.kreplay.cli.ExitCodes;
import io.kreplay.cli.GenerateCommand;
import io.kreplay.cli.InspectCommand;
import io.kreplay.cli.RecordCommand;
import io.kreplay.cli.ReplayCommand;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine;
import picocli.CommandLine.Command;

/** Command-line entry point. */
@Command(
    name = "kreplay",
    mixinStandardHelpOptions = true,
    versionProvider = Main.Version.class,
    description = "Record Kafka traffic and replay it with its original timing.",
    subcommands = {
      RecordCommand.class,
      ReplayCommand.class,
      GenerateCommand.class,
      InspectCommand.class,
      CadenceCommand.class,
      CommandLine.HelpCommand.class
    })
public final class Main {
  private static final Logger log = LoggerFactory.getLogger(Main.class);

  public static void main(String[] args) {
    System.exit(run(args));
  }

  /** Kafka only resolves config providers listed in this system property. */
  static final String ALLOWED_CONFIG_PROVIDERS = "org.apache.kafka.automatic.config.providers";

  /** Runs the CLI and returns the exit code, without exiting the JVM. */
  public static int run(String... args) {
    if (System.getProperty(ALLOWED_CONFIG_PROVIDERS) == null) {
      System.setProperty(
          ALLOWED_CONFIG_PROVIDERS,
          String.join(",", io.kreplay.cli.KafkaOptions.configProviderClasses()));
    }
    CommandLine cli = new CommandLine(new Main());
    cli.setCaseInsensitiveEnumValuesAllowed(true);
    // Invalid arguments, including ones a command rejects after parsing, exit with USAGE.
    cli.setExitCodeExceptionMapper(
        e -> e instanceof CommandLine.ParameterException ? ExitCodes.USAGE : ExitCodes.ERROR);
    cli.setExecutionExceptionHandler(
        (e, commandLine, parseResult) -> {
          log.error("{}", messageOf(e));
          log.debug("Stack trace", e);
          return ExitCodes.ERROR;
        });
    return cli.execute(args);
  }

  private static String messageOf(Throwable e) {
    String message = e.getMessage();
    return message == null ? e.toString() : message;
  }

  static final class Version implements CommandLine.IVersionProvider {
    @Override
    public String[] getVersion() {
      String version = Main.class.getPackage().getImplementationVersion();
      return new String[] {"kreplay " + (version == null ? "dev" : version)};
    }
  }
}
