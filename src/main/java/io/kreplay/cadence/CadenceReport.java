package io.kreplay.cadence;

import io.kreplay.replay.LatencyStats;
import io.kreplay.util.Json;
import java.util.List;
import java.util.Locale;

/**
 * Outcome of a cadence analysis.
 *
 * @param topic the topics that were read, separated by commas
 * @param runId the run that was measured, or {@code null} for every run in the topic
 * @param arrivalClock {@code LogAppendTime} when arrival is the broker's append time
 * @param skipped records without timing headers or from other runs
 * @param result the summaries across every topic
 * @param topics the summaries of each topic
 */
public record CadenceReport(
    String topic,
    String runId,
    String arrivalClock,
    long skipped,
    CadenceStats.Result result,
    List<TopicCadence> topics) {

  public CadenceReport {
    topics = List.copyOf(topics);
  }

  /**
   * Cadence of one topic.
   *
   * @param topic the topic
   * @param arrivalClock {@code LogAppendTime} when arrival is the broker's append time
   * @param result the summaries of this topic's records
   */
  public record TopicCadence(String topic, String arrivalClock, CadenceStats.Result result) {}

  /**
   * The largest difference between the median delays of two topics with records, in microseconds:
   * how far apart in time the topics arrived compared with their shared schedule. Zero for a single
   * topic. Broker timestamps have millisecond resolution, so values under about a millisecond are
   * rounding.
   */
  public long topicSkewMicros() {
    long min = Long.MAX_VALUE;
    long max = Long.MIN_VALUE;
    for (TopicCadence t : topics) {
      if (t.result().messages() == 0) {
        continue;
      }
      min = Math.min(min, t.result().medianDelayMicros());
      max = Math.max(max, t.result().medianDelayMicros());
    }
    return min == Long.MAX_VALUE ? 0 : max - min;
  }

  public String toText() {
    StringBuilder extra = new StringBuilder();
    if (topics.size() > 1) {
      extra.append(
          String.format(Locale.ROOT, "%n  topic skew (us) %d between medians", topicSkewMicros()));
      for (TopicCadence t : topics) {
        extra.append(
            String.format(
                Locale.ROOT,
                "%n  topic %s: %d compared, median delay %d us, jitter p99 %.1f us,"
                    + " interval p99 %.1f us (%s)",
                t.topic(),
                t.result().messages(),
                t.result().medianDelayMicros(),
                t.result().jitter().p99Micros(),
                t.result().intervalError().p99Micros(),
                t.arrivalClock()));
      }
    }
    return summaryText() + extra;
  }

  private String summaryText() {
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
          "intervalErrorMicros": %s,
          "topicSkewMicros": %d,
          "topics": [%s]
        }
        """,
        Json.quote(topic),
        runId == null ? "null" : Json.quote(runId),
        Json.quote(arrivalClock),
        result.messages(),
        skipped,
        result.minDelayMicros(),
        result.medianDelayMicros(),
        json(result.delay()),
        json(result.jitter()),
        json(result.intervalError()),
        topicSkewMicros(),
        String.join(", ", topics.stream().map(CadenceReport::json).toList()));
  }

  private static String json(TopicCadence t) {
    CadenceStats.Result r = t.result();
    return String.format(
        Locale.ROOT,
        "{\"topic\": %s, \"arrivalClock\": %s, \"messages\": %d, \"minDelayMicros\": %d,"
            + " \"medianDelayMicros\": %d, \"delayMicros\": %s, \"jitterMicros\": %s,"
            + " \"intervalErrorMicros\": %s}",
        Json.quote(t.topic()),
        Json.quote(t.arrivalClock()),
        r.messages(),
        r.minDelayMicros(),
        r.medianDelayMicros(),
        json(r.delay()),
        json(r.jitter()),
        json(r.intervalError()));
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
}
