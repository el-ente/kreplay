package io.kreplay.generate;

import io.kreplay.scenario.ScenarioHeader;
import io.kreplay.scenario.ScenarioRecord;
import io.kreplay.scenario.ScenarioWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.SplittableRandom;

/**
 * Generates a scenario with a controlled message rate and optional periodic bursts, to measure
 * replay precision against a known cadence.
 *
 * <p>Timestamps have millisecond resolution, like Kafka's. For each millisecond the generator adds
 * {@code rate / 1000} to an accumulator and emits its integer part, so fractional rates are exact
 * over time and several records may share one millisecond.
 */
public final class SyntheticScenario {

  /**
   * Generator parameters.
   *
   * @param rate base rate in messages per second
   * @param duration scenario length
   * @param burstRate rate during bursts, in messages per second
   * @param burstEvery time between the starts of consecutive bursts; {@link Duration#ZERO} for none
   * @param burstLength length of each burst
   * @param valueSize bytes in each record value
   * @param keyCount number of distinct keys
   * @param partitions number of source partitions to spread records across
   * @param seed random seed, for reproducible scenarios
   */
  public record Options(
      double rate,
      Duration duration,
      double burstRate,
      Duration burstEvery,
      Duration burstLength,
      int valueSize,
      int keyCount,
      int partitions,
      long seed) {
    public Options {
      if (!(rate >= 0) || !(burstRate >= 0)) {
        throw new IllegalArgumentException("rates must not be negative");
      }
      Objects.requireNonNull(duration, "duration");
      Objects.requireNonNull(burstEvery, "burstEvery");
      Objects.requireNonNull(burstLength, "burstLength");
      if (duration.toMillis() <= 0) {
        throw new IllegalArgumentException("duration must be at least 1 ms");
      }
      if (burstEvery.isNegative() || burstLength.isNegative()) {
        throw new IllegalArgumentException("burst durations must not be negative");
      }
      if (!burstEvery.isZero() && burstLength.compareTo(burstEvery) > 0) {
        throw new IllegalArgumentException("burst length must not exceed burst interval");
      }
      if (valueSize < 0 || keyCount < 1 || partitions < 1) {
        throw new IllegalArgumentException("value size >= 0, keys >= 1 and partitions >= 1");
      }
    }

    boolean inBurst(long millis) {
      if (burstEvery.isZero() || burstLength.isZero()) {
        return false;
      }
      return millis % burstEvery.toMillis() < burstLength.toMillis();
    }

    String describe() {
      String base = String.format(Locale.ROOT, "synthetic %.0f msg/s for %s", rate, duration);
      if (burstEvery.isZero() || burstLength.isZero()) {
        return base;
      }
      return base
          + String.format(
              Locale.ROOT,
              ", bursts of %.0f msg/s for %s every %s",
              burstRate,
              burstLength,
              burstEvery);
    }
  }

  private SyntheticScenario() {}

  /** Writes the scenario to {@code output} and returns the number of records. */
  public static long generate(Options options, Path output) throws IOException {
    SplittableRandom random = new SplittableRandom(options.seed());
    long baseTimestamp = Instant.now().toEpochMilli();
    long durationMillis = options.duration().toMillis();
    double accumulator = 0;
    long offset = 0;
    try (ScenarioWriter writer =
        new ScenarioWriter(
            output, new ScenarioHeader(options.describe(), "Synthetic", Instant.now()))) {
      for (long ms = 0; ms < durationMillis; ms++) {
        double rate = options.inBurst(ms) ? options.burstRate() : options.rate();
        accumulator += rate / 1000.0;
        // The epsilon absorbs floating-point error, so 100 msg/s for 1 s yields 100, not 99.
        long count = (long) (accumulator + 1e-9);
        accumulator -= count;
        for (long i = 0; i < count; i++) {
          int keyIndex = random.nextInt(options.keyCount());
          byte[] key = ("key-" + keyIndex).getBytes(StandardCharsets.UTF_8);
          byte[] value = new byte[options.valueSize()];
          random.nextBytes(value);
          writer.append(
              new ScenarioRecord(
                  baseTimestamp + ms,
                  keyIndex % options.partitions(),
                  offset++,
                  key,
                  value,
                  List.of()));
        }
      }
      writer.commit();
      return writer.count();
    }
  }
}
