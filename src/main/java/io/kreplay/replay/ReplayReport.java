package io.kreplay.replay;

import io.kreplay.util.Json;
import java.time.Duration;
import java.util.List;
import java.util.Locale;

/**
 * Outcome of a replay run.
 *
 * @param runId identifier stamped on the replayed records, or {@code null}
 * @param scenario description of the replayed scenario (its source)
 * @param speed the speed factor used
 * @param messages records handed to the sender
 * @param failures records that could not be delivered
 * @param scenarioSpan time between the first and last record timestamps, divided by speed
 * @param elapsed wall time from the scheduled start to the last send
 * @param lag how late each send was issued relative to its scheduled time
 * @param sendCall how long each call into the sender took
 * @param ack time from each send to the broker's acknowledgement (empty for a dry run)
 * @param starvations times the scheduler had to wait for the file reader
 * @param stopped whether the run was interrupted before the end of the scenario
 * @param windows lag per time window, when interval reporting is on
 * @param gc garbage collector activity during the run
 * @param topics what was sent for each source topic of the scenario
 */
public record ReplayReport(
    String runId,
    String scenario,
    double speed,
    long messages,
    long failures,
    Duration scenarioSpan,
    Duration elapsed,
    LatencyStats.Summary lag,
    LatencyStats.Summary sendCall,
    LatencyStats.Summary ack,
    long starvations,
    boolean stopped,
    List<Window> windows,
    List<GcActivity> gc,
    List<TopicActivity> topics) {

  public ReplayReport {
    windows = List.copyOf(windows);
    gc = List.copyOf(gc);
    topics = List.copyOf(topics);
  }

  /**
   * What was sent for one source topic of the scenario.
   *
   * @param source the topic the records were recorded from
   * @param target the topic they were published to, or {@code null} for a dry run
   * @param messages records of this topic handed to the sender
   * @param failures records of this topic that could not be delivered
   * @param lag lag of this topic's sends
   */
  public record TopicActivity(
      String source, String target, long messages, long failures, LatencyStats.Summary lag) {}

  /**
   * Lag within one time window of the run.
   *
   * @param start offset of the window from the start of the run
   * @param length window length
   * @param lag lag of the sends issued in the window
   * @param ack acknowledgement latency of the acks received in the window
   */
  public record Window(
      Duration start, Duration length, LatencyStats.Summary lag, LatencyStats.Summary ack) {}

  /**
   * Activity of one garbage collector during the run.
   *
   * @param collector the collector's name as the JVM reports it
   * @param count collections or pauses
   * @param totalMillis summed duration
   * @param maxMillis longest single duration
   */
  public record GcActivity(String collector, long count, long totalMillis, long maxMillis) {}

  public double messagesPerSecond() {
    double seconds = elapsed.toNanos() / 1e9;
    return seconds <= 0 ? 0 : messages / seconds;
  }

  /** A multi-line human-readable summary. */
  public String toText() {
    StringBuilder extra = new StringBuilder();
    for (TopicActivity t : topics) {
      extra.append(
          String.format(
              Locale.ROOT,
              "%n  topic         %s -> %s: %d sent, %d failed, lag p99 %.1f us",
              t.source(),
              t.target() == null ? "(dry run)" : t.target(),
              t.messages(),
              t.failures(),
              t.lag().p99Micros()));
    }
    for (GcActivity g : gc) {
      extra.append(
          String.format(
              Locale.ROOT,
              "%n  gc            %s: %d, total %d ms, max %d ms",
              g.collector(),
              g.count(),
              g.totalMillis(),
              g.maxMillis()));
    }
    for (Window w : windows) {
      extra.append(
          String.format(
              Locale.ROOT,
              "%n  window %6ds  %d msgs, lag p50 %.1f  p99 %.1f  p99.9 %.1f  max %.1f us;"
                  + " ack p99 %.1f us",
              w.start().toSeconds(),
              w.lag().count(),
              w.lag().p50Micros(),
              w.lag().p99Micros(),
              w.lag().p999Micros(),
              w.lag().maxMicros(),
              w.ack().p99Micros()));
    }
    return summaryText() + extra;
  }

  private String summaryText() {
    return String.format(
        Locale.ROOT,
        """
        Replay summary
          scenario      %s (speed x%s)
          messages      %d sent, %d failed%s
          duration      %.3f s scheduled, %.3f s actual, %.0f msg/s
          lag (us)      p50 %.1f  p90 %.1f  p99 %.1f  p99.9 %.1f  max %.1f  mean %.1f
          lag <= 1 ms   %.3f %%
          send call (us) p50 %.1f  p99 %.1f  p99.9 %.1f  max %.1f
          ack (us)      p50 %.1f  p99 %.1f  p99.9 %.1f  max %.1f  (%d acks)
          starvations   %d
          run id        %s""",
        scenario,
        trim(speed),
        messages,
        failures,
        stopped ? " (stopped early)" : "",
        scenarioSpan.toNanos() / 1e9,
        elapsed.toNanos() / 1e9,
        messagesPerSecond(),
        lag.p50Micros(),
        lag.p90Micros(),
        lag.p99Micros(),
        lag.p999Micros(),
        lag.maxMicros(),
        lag.meanMicros(),
        lag.withinOneMsPercent(),
        sendCall.p50Micros(),
        sendCall.p99Micros(),
        sendCall.p999Micros(),
        sendCall.maxMicros(),
        ack.p50Micros(),
        ack.p99Micros(),
        ack.p999Micros(),
        ack.maxMicros(),
        ack.count(),
        starvations,
        runId == null ? "-" : runId);
  }

  /** A JSON object with every field, for scripts and CI. */
  public String toJson() {
    return String.format(
        Locale.ROOT,
        """
        {
          "runId": %s,
          "scenario": %s,
          "speed": %s,
          "messages": %d,
          "failures": %d,
          "scenarioSpanSeconds": %.6f,
          "elapsedSeconds": %.6f,
          "messagesPerSecond": %.1f,
          "lagMicros": %s,
          "sendCallMicros": %s,
          "ackMicros": %s,
          "starvations": %d,
          "stopped": %s,
          "topics": [%s],
          "gc": [%s],
          "windows": [%s],
          "environment": {"javaVersion": %s, "availableProcessors": %d, "os": %s}
        }
        """,
        runId == null ? "null" : Json.quote(runId),
        Json.quote(scenario),
        trim(speed),
        messages,
        failures,
        scenarioSpan.toNanos() / 1e9,
        elapsed.toNanos() / 1e9,
        messagesPerSecond(),
        json(lag),
        json(sendCall),
        json(ack),
        starvations,
        stopped,
        String.join(", ", topics.stream().map(ReplayReport::json).toList()),
        String.join(", ", gc.stream().map(ReplayReport::json).toList()),
        String.join(", ", windows.stream().map(ReplayReport::json).toList()),
        Json.quote(System.getProperty("java.version")),
        Runtime.getRuntime().availableProcessors(),
        Json.quote(System.getProperty("os.name") + " " + System.getProperty("os.arch")));
  }

  private static String json(TopicActivity t) {
    return String.format(
        Locale.ROOT,
        "{\"source\": %s, \"target\": %s, \"messages\": %d, \"failures\": %d,"
            + " \"lagMicros\": %s}",
        Json.quote(t.source()),
        t.target() == null ? "null" : Json.quote(t.target()),
        t.messages(),
        t.failures(),
        json(t.lag()));
  }

  private static String json(GcActivity g) {
    return String.format(
        Locale.ROOT,
        "{\"collector\": %s, \"count\": %d, \"totalMillis\": %d, \"maxMillis\": %d}",
        Json.quote(g.collector()),
        g.count(),
        g.totalMillis(),
        g.maxMillis());
  }

  private static String json(Window w) {
    return String.format(
        Locale.ROOT,
        "{\"startSeconds\": %.3f, \"lengthSeconds\": %.3f, \"lagMicros\": %s,"
            + " \"ackMicros\": %s}",
        w.start().toNanos() / 1e9,
        w.length().toNanos() / 1e9,
        json(w.lag()),
        json(w.ack()));
  }

  private static String json(LatencyStats.Summary s) {
    return String.format(
        Locale.ROOT,
        "{\"count\": %d, \"mean\": %.2f, \"p50\": %.2f, \"p90\": %.2f, \"p99\": %.2f,"
            + " \"p999\": %.2f, \"max\": %.2f, \"withinOneMsPercent\": %.4f}",
        s.count(),
        s.meanMicros(),
        s.p50Micros(),
        s.p90Micros(),
        s.p99Micros(),
        s.p999Micros(),
        s.maxMicros(),
        s.withinOneMsPercent());
  }

  private static String trim(double value) {
    return value == Math.rint(value) ? Long.toString((long) value) : Double.toString(value);
  }
}
