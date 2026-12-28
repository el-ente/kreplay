package io.kreplay.cli;

/** Process exit codes. */
public final class ExitCodes {
  public static final int OK = 0;
  public static final int ERROR = 1;
  public static final int USAGE = 2;
  public static final int SEND_FAILURES = 3;
  public static final int EMPTY = 4;

  private ExitCodes() {}
}
