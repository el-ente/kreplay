package io.kreplay.replay;

import io.kreplay.scenario.ScenarioReader;
import io.kreplay.scenario.ScenarioRecord;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Replays a scenario file through a {@link RecordSender}, reproducing the original gaps between
 * records, and measures how faithfully it did so.
 *
 * <p>Records of every topic in the scenario share one timeline, so their relative timing across
 * topics is kept. The timed loop runs on a dedicated thread. For each record it waits until the
 * scheduled instant with a {@link PreciseWaiter}, records the lag (actual minus scheduled), and
 * hands the record to the sender, which must not block.
 */
public final class Replayer {
  private static final Logger log = LoggerFactory.getLogger(Replayer.class);
  private static final long START_DELAY_NANOS = TimeUnit.MILLISECONDS.toNanos(20);
  private static final long WARM_UP_STEP_NANOS = 50_000;
  private static final long SLOW_SEND_NANOS = TimeUnit.MILLISECONDS.toNanos(1);

  private final ReplayOptions options;
  private final PreciseWaiter waiter;
  private volatile boolean stopRequested;

  public Replayer(ReplayOptions options) {
    this.options = options;
    this.waiter = new PreciseWaiter(options.spinThresholdNanos());
  }

  /** Asks a running replay to stop after the current record. Safe to call from any thread. */
  public void requestStop() {
    stopRequested = true;
  }

  /** Replays the scenario at {@code path}, blocking until every record has been sent. */
  public ReplayReport replay(Path path, RecordSender sender)
      throws IOException, InterruptedException {
    try (ScenarioReader reader = new ScenarioReader(path);
        PrefetchingSource source = new PrefetchingSource(reader, options.prefetchBytes())) {
      String scenario = reader.header().source();
      List<String> topics = reader.header().topicNames();
      source.start();
      source.awaitPrimed();
      sender.prepare();
      warmUp();

      try (GcMonitor gc = new GcMonitor();
          IntervalLagRecorder intervals =
              options.reportInterval().isZero()
                  ? null
                  : new IntervalLagRecorder(options.reportInterval())) {
        ConcurrentLatencyStats ack = new ConcurrentLatencyStats();
        sender.onAck(
            nanos -> {
              ack.record(nanos);
              if (intervals != null) {
                intervals.recordAck(nanos);
              }
            });
        Run run = new Run(source, sender, scenario, topics, intervals);
        Thread scheduler = new Thread(run, "kreplay-scheduler");
        scheduler.start();
        scheduler.join();
        if (run.failure != null) {
          throw new IllegalStateException(
              "Replay failed: " + run.failure.getMessage(), run.failure);
        }
        List<ReplayReport.GcActivity> gcActivity = gc.snapshot();
        log.info("Waiting for {} in-flight sends to complete", run.sent);
        sender.flush();
        List<ReplayReport.Window> windows = intervals == null ? List.of() : intervals.finish();
        return run.report(
            sender.runId(),
            ack.summary(),
            sender.failures(),
            source.starvations(),
            windows,
            gcActivity);
      }
    }
  }

  /** Exercises the wait and measurement path so the timed run starts with compiled code. */
  private void warmUp() {
    long warmUpNanos = options.warmUp().toNanos();
    if (warmUpNanos == 0) {
      return;
    }
    log.info("Warming up for {} ms", options.warmUp().toMillis());
    LatencyStats scratch = new LatencyStats();
    Schedule schedule = new Schedule(System.nanoTime(), 0, 1.0);
    long end = System.nanoTime() + warmUpNanos;
    long step = 0;
    while (System.nanoTime() < end && !stopRequested) {
      long target = schedule.targetNanos(0) + step * WARM_UP_STEP_NANOS;
      waiter.waitUntil(target);
      scratch.record(System.nanoTime() - target);
      step++;
    }
  }

  private final class Run implements Runnable {
    private final PrefetchingSource source;
    private final RecordSender sender;
    private final String scenario;
    private final IntervalLagRecorder intervals;
    private final LatencyStats lag = new LatencyStats();
    private final LatencyStats sendCall = new LatencyStats();
    private final List<String> topics;
    // Per scenario topic. With a single topic its lag is the overall lag, recorded once.
    private final long[] sentByTopic;
    private final LatencyStats[] lagByTopic;
    private long sent;
    private long startNanos;
    private long lastSendNanos;
    private long firstTimestamp;
    private long lastTimestamp;
    private boolean stopped;
    private Throwable failure;

    Run(
        PrefetchingSource source,
        RecordSender sender,
        String scenario,
        List<String> topics,
        IntervalLagRecorder intervals) {
      this.intervals = intervals;
      this.topics = topics;
      this.sentByTopic = new long[topics.size()];
      this.lagByTopic = new LatencyStats[topics.size()];
      if (topics.size() == 1) {
        lagByTopic[0] = lag;
      } else {
        for (int i = 0; i < topics.size(); i++) {
          lagByTopic[i] = new LatencyStats();
        }
      }
      this.source = source;
      this.sender = sender;
      this.scenario = scenario;
    }

    @Override
    public void run() {
      try {
        ScenarioRecord record = source.take();
        if (record == null) {
          log.warn("Scenario {} is empty; nothing to replay", scenario);
          return;
        }
        firstTimestamp = record.timestamp();
        startNanos = System.nanoTime() + START_DELAY_NANOS;
        lastSendNanos = startNanos;
        if (intervals != null) {
          intervals.start(startNanos);
        }
        Schedule schedule = new Schedule(startNanos, firstTimestamp, options.speed());
        List<ScenarioRecord> group = new ArrayList<>();
        while (record != null) {
          if (stopRequested) {
            stopped = true;
            break;
          }
          if (options.spreadWithinMillisecond()) {
            group.clear();
            group.add(record);
            ScenarioRecord next;
            while ((next = source.take()) != null && next.timestamp() == record.timestamp()) {
              group.add(next);
            }
            for (int i = 0; i < group.size(); i++) {
              send(group.get(i), schedule.targetNanos(record.timestamp(), i, group.size()));
            }
            record = next;
          } else {
            send(record, schedule.targetNanos(record.timestamp()));
            record = source.take();
          }
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        stopped = true;
      } catch (RuntimeException e) {
        failure = e;
      }
    }

    private void send(ScenarioRecord record, long target) {
      Throwable fatal = sender.fatalError();
      if (fatal != null) {
        throw new IllegalStateException("Stopping: " + fatal.getMessage(), fatal);
      }
      waiter.waitUntil(target);
      long before = System.nanoTime();
      lag.record(before - target);
      int topic = record.topicIndex();
      sentByTopic[topic]++;
      if (lagByTopic.length > 1) {
        lagByTopic[topic].record(before - target);
      }
      if (intervals != null) {
        intervals.record(before - target);
      }
      sender.send(record, target, before);
      long after = System.nanoTime();
      sendCall.record(after - before);
      if (after - target > SLOW_SEND_NANOS && log.isDebugEnabled()) {
        log.debug(
            "Message {} at {} ms into the run: lag {} us, send call {} us",
            sent,
            (before - startNanos) / 1_000_000,
            (before - target) / 1_000,
            (after - before) / 1_000);
      }
      lastSendNanos = after;
      lastTimestamp = record.timestamp();
      sent++;
    }

    ReplayReport report(
        String runId,
        LatencyStats.Summary ack,
        long failures,
        long starvations,
        List<ReplayReport.Window> windows,
        List<ReplayReport.GcActivity> gcActivity) {
      Duration span =
          Duration.ofNanos(Math.round((lastTimestamp - firstTimestamp) * 1e6 / options.speed()));
      Duration elapsed = Duration.ofNanos(sent == 0 ? 0 : lastSendNanos - startNanos);
      List<ReplayReport.TopicActivity> perTopic = new ArrayList<>();
      for (int i = 0; i < topics.size(); i++) {
        perTopic.add(
            new ReplayReport.TopicActivity(
                topics.get(i),
                sender.target(i),
                sentByTopic[i],
                sender.failures(i),
                lagByTopic[i].summary()));
      }
      return new ReplayReport(
          runId,
          scenario,
          options.speed(),
          sent,
          failures,
          sent == 0 ? Duration.ZERO : span,
          elapsed,
          lag.summary(),
          sendCall.summary(),
          ack,
          starvations,
          stopped,
          windows,
          gcActivity,
          perTopic);
    }
  }
}
