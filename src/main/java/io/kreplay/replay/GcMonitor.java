package io.kreplay.replay;

import com.sun.management.GarbageCollectionNotificationInfo;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.management.ListenerNotFoundException;
import javax.management.Notification;
import javax.management.NotificationEmitter;
import javax.management.NotificationListener;
import javax.management.openmbean.CompositeData;

/**
 * Collects garbage collector activity during a run. For ZGC, the collectors named "... Pauses"
 * report real stop-the-world pauses and those named "... Cycles" report concurrent work. Durations
 * come from the JVM with millisecond resolution.
 */
final class GcMonitor implements AutoCloseable {
  private final Map<String, Stats> stats = new LinkedHashMap<>();
  private final List<NotificationEmitter> emitters = new ArrayList<>();
  private final NotificationListener listener = this::onNotification;

  GcMonitor() {
    for (GarbageCollectorMXBean bean : ManagementFactory.getGarbageCollectorMXBeans()) {
      stats.put(bean.getName(), new Stats());
      if (bean instanceof NotificationEmitter emitter) {
        emitter.addNotificationListener(listener, null, null);
        emitters.add(emitter);
      }
    }
  }

  private void onNotification(Notification notification, Object handback) {
    if (!GarbageCollectionNotificationInfo.GARBAGE_COLLECTION_NOTIFICATION.equals(
        notification.getType())) {
      return;
    }
    GarbageCollectionNotificationInfo info =
        GarbageCollectionNotificationInfo.from((CompositeData) notification.getUserData());
    long durationMillis = info.getGcInfo().getDuration();
    synchronized (this) {
      Stats s = stats.computeIfAbsent(info.getGcName(), name -> new Stats());
      s.count++;
      s.totalMillis += durationMillis;
      s.maxMillis = Math.max(s.maxMillis, durationMillis);
    }
  }

  /** One entry per collector that ran at least once. */
  synchronized List<ReplayReport.GcActivity> snapshot() {
    List<ReplayReport.GcActivity> out = new ArrayList<>();
    stats.forEach(
        (name, s) -> {
          if (s.count > 0) {
            out.add(new ReplayReport.GcActivity(name, s.count, s.totalMillis, s.maxMillis));
          }
        });
    return out;
  }

  @Override
  public void close() {
    for (NotificationEmitter emitter : emitters) {
      try {
        emitter.removeNotificationListener(listener);
      } catch (ListenerNotFoundException e) {
        // Already removed.
      }
    }
  }

  private static final class Stats {
    long count;
    long totalMillis;
    long maxMillis;
  }
}
