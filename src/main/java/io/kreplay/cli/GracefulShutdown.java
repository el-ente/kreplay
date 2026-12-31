package io.kreplay.cli;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * On Ctrl+C or SIGTERM, asks the running command to stop and keeps the JVM alive until it has
 * finished cleanly (written its file, flushed its producer), up to a grace period.
 */
final class GracefulShutdown implements AutoCloseable {
  private static final long GRACE_SECONDS = 60;

  private final CountDownLatch done = new CountDownLatch(1);
  private final Thread hook;

  GracefulShutdown(Runnable stopAction) {
    this.hook =
        new Thread(
            () -> {
              stopAction.run();
              try {
                done.await(GRACE_SECONDS, TimeUnit.SECONDS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
            },
            "kreplay-shutdown");
    Runtime.getRuntime().addShutdownHook(hook);
  }

  @Override
  public void close() {
    done.countDown();
    try {
      Runtime.getRuntime().removeShutdownHook(hook);
    } catch (IllegalStateException e) {
      // The JVM is already shutting down; the hook is waiting on the latch released above.
    }
  }
}
