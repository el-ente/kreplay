package io.kreplay.cadence;

import io.kreplay.replay.LatencyStats;
import java.util.Locale;

/**
 * Outcome of a cadence analysis.
 *
 * @param topic the topic that was read
 * @param runId the run that was measured, or {@code null} for every run in the topic
 * @param arrivalClock {@code LogAppendTime} when arrival is the broker's append time
 * @param skipped records without timing headers or from other runs
 * @param result the summaries
 */
public record CadenceReport(
    String topic, String runId, String arrivalClock, long skipped, CadenceStats.Result result) {

  public String toText() {
    return String.format(
        Locale.ROOT,
        """
        Cadence summary
          topic           %s (run %s, arrival clock %s)
          messages        %d compared, %d skipped
          delay (us)      median %d, min %d, p99 %.1f, p99.9 %.1f, max %.1f
          jitter (us)     p50 %.1f  p99 %.1f  p99.9 %.1f  max %.1f  (%.3f %% within 1 ms)
          interval (us)   p50 %.1f  p99 %.1f  p99.9 %.1f  max %.1f  (%.3f %% within 1 ms)""",
        topic,
        runId == null ? "any" : runId,
        arrivalClock,
        result.messages(),
        skipped,
        result.medianDelayMicros(),
        result.minDelayMicros(),
        result.delay().p99Micros(),
        result.delay().p999Micros(),
        result.delay().maxMicros(),
        result.jitter().p50Micros(),
        result.jitter().p99Micros(),
        result.jitter().p999Micros(),
        result.jitter().maxMicros(),
        result.jitter().withinOneMsPercent(),
        result.intervalError().p50Micros(),
        result.intervalError().p99Micros(),
        result.intervalError().p999Micros(),
        result.intervalError().maxMicros(),
        result.intervalError().withinOneMsPercent());
  }

  public String toJson() {
    return String.format(
        Locale.ROOT,
        """
        {
          "kind": "cadence",
          "topic": %s,
          "runId": %s,
          "arrivalClock": %s,
          "messages": %d,
          "skipped": %d,
          "minDelayMicros": %d,
          "medianDelayMicros": %d,
          "delayMicros": %s,
          "jitterMicros": %s,
          "intervalErrorMicros": %s
        }
        """,
        quote(topic),
        runId == null ? "null" : quote(runId),
        quote(arrivalClock),
        result.messages(),
        skipped,
        result.minDelayMicros(),
        result.medianDelayMicros(),
        json(result.delay()),
        json(result.jitter()),
        json(result.intervalError()));
  }

  private static String json(LatencyStats.Summary s) {
    return String.format(
        Locale.ROOT,
        "{\"count\": %d, \"p50\": %.2f, \"p90\": %.2f, \"p99\": %.2f, \"p999\": %.2f,"
            + " \"max\": %.2f, \"withinOneMsPercent\": %.4f}",
        s.count(),
        s.p50Micros(),
        s.p90Micros(),
        s.p99Micros(),
        s.p999Micros(),
        s.maxMicros(),
        s.withinOneMsPercent());
  }

  private static String quote(String value) {
    StringBuilder sb = new StringBuilder("\"");
    for (char c : value.toCharArray()) {
      if (c == '"' || c == '\\') {
        sb.append('\\');
      }
      sb.append(c < 0x20 ? ' ' : c);
    }
    return sb.append('"').toString();
  }
}
