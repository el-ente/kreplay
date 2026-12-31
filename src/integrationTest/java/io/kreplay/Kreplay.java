package io.kreplay;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Runs kreplay commands for integration tests: in this JVM, or, when the system property {@code
 * kreplay.binary} names a launcher, as that packaged program in its own process. The second mode
 * checks a distribution as users receive it, for example that its bundled Java runtime includes
 * every module the security setups need.
 */
final class Kreplay {
  private static final String BINARY = System.getProperty("kreplay.binary");

  private Kreplay() {}

  static int run(String... args) throws IOException, InterruptedException {
    if (BINARY == null || BINARY.isBlank()) {
      return Main.run(args);
    }
    List<String> command = new ArrayList<>();
    command.add(BINARY);
    command.addAll(List.of(args));
    Process process = new ProcessBuilder(command).inheritIO().start();
    if (!process.waitFor(5, TimeUnit.MINUTES)) {
      process.destroyForcibly();
      throw new IllegalStateException("kreplay did not finish: " + command);
    }
    return process.exitValue();
  }
}
