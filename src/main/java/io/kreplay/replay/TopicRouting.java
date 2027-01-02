package io.kreplay.replay;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Decides which topic each source topic of a scenario is replayed into.
 *
 * <p>A single-topic scenario can name its target with {@code --topic}. A scenario of any size can
 * name a target per source topic with {@code --topic-map SRC=DST}, and {@code --keep-topic-names}
 * publishes every source topic the map does not name into a topic with the same name. Every source
 * topic needs a target: leaving one out is an error rather than a silent skip, because skipping
 * part of a recording changes the traffic under test.
 */
public final class TopicRouting {

  private TopicRouting() {}

  /**
   * Resolves the target of every source topic.
   *
   * @param sources the scenario's topics, in header order
   * @param target the single target topic ({@code --topic}), or {@code null}
   * @param map explicit source-to-target names ({@code --topic-map}); may be empty
   * @param keepNames publish unmapped source topics to topics with the same name
   * @return the target of each source topic, indexed like {@code sources}
   * @throws IllegalArgumentException when the options are inconsistent or leave a topic unmapped
   */
  public static List<String> resolve(
      List<String> sources, String target, Map<String, String> map, boolean keepNames) {
    Map<String, String> explicit = map == null ? Map.of() : new LinkedHashMap<>(map);
    if (target != null) {
      if (!explicit.isEmpty() || keepNames) {
        throw new IllegalArgumentException(
            "--topic cannot be combined with --topic-map or --keep-topic-names");
      }
      if (sources.size() > 1) {
        throw new IllegalArgumentException(
            "The scenario holds "
                + sources.size()
                + " topics ("
                + String.join(", ", sources)
                + "), so --topic is ambiguous. Give each one a target with --topic-map SRC=DST,"
                + " or use --keep-topic-names.");
      }
      checkName(target, "--topic");
      return List.of(target);
    }
    for (Map.Entry<String, String> entry : explicit.entrySet()) {
      if (!sources.contains(entry.getKey())) {
        throw new IllegalArgumentException(
            "--topic-map names "
                + entry.getKey()
                + ", which is not in the scenario. Its topics are: "
                + String.join(", ", sources));
      }
      checkName(entry.getValue(), "--topic-map " + entry.getKey());
    }
    List<String> targets = new ArrayList<>(sources.size());
    List<String> unmapped = new ArrayList<>();
    for (String source : sources) {
      String mapped = explicit.get(source);
      if (mapped == null && keepNames) {
        mapped = source;
      }
      if (mapped == null) {
        unmapped.add(source);
      }
      targets.add(mapped);
    }
    if (!unmapped.isEmpty()) {
      String hint =
          sources.size() == 1
              ? "Give it with --topic, --topic-map " + sources.get(0) + "=DST"
              : "Give each one with --topic-map SRC=DST";
      throw new IllegalArgumentException(
          "No target topic for "
              + String.join(", ", unmapped)
              + ". "
              + hint
              + ", or use --keep-topic-names to publish to topics with the same names.");
    }
    return List.copyOf(targets);
  }

  /** Target topics that more than one source topic is replayed into. */
  public static Set<String> sharedTargets(List<String> targets) {
    Set<String> seen = new HashSet<>();
    Set<String> shared = new java.util.TreeSet<>();
    for (String target : targets) {
      if (!seen.add(target)) {
        shared.add(target);
      }
    }
    return shared;
  }

  private static void checkName(String name, String option) {
    if (name == null || name.isBlank()) {
      throw new IllegalArgumentException(option + " needs a topic name");
    }
  }
}
