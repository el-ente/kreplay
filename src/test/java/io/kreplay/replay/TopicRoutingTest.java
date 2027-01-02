package io.kreplay.replay;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class TopicRoutingTest {
  private static final List<String> TWO = List.of("orders", "payments");

  @Test
  void singleTopicUsesTheTargetTopic() {
    assertThat(TopicRouting.resolve(List.of("orders"), "orders-test", Map.of(), false))
        .containsExactly("orders-test");
  }

  @Test
  void mapsEveryTopicInHeaderOrder() {
    Map<String, String> map = new LinkedHashMap<>();
    map.put("payments", "payments-test");
    map.put("orders", "orders-test");
    assertThat(TopicRouting.resolve(TWO, null, map, false))
        .containsExactly("orders-test", "payments-test");
  }

  @Test
  void keepsNamesOfTopicsTheMapDoesNotName() {
    assertThat(TopicRouting.resolve(TWO, null, Map.of("orders", "orders-test"), true))
        .containsExactly("orders-test", "payments");
    assertThat(TopicRouting.resolve(TWO, null, Map.of(), true)).isEqualTo(TWO);
  }

  @Test
  void mapAlsoWorksForASingleTopic() {
    assertThat(TopicRouting.resolve(List.of("orders"), null, Map.of("orders", "x"), false))
        .containsExactly("x");
  }

  @Test
  void rejectsASingleTargetForSeveralTopics() {
    assertThatThrownBy(() -> TopicRouting.resolve(TWO, "target", Map.of(), false))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("2 topics (orders, payments)")
        .hasMessageContaining("--topic-map");
  }

  @Test
  void rejectsUnmappedTopics() {
    assertThatThrownBy(() -> TopicRouting.resolve(TWO, null, Map.of("orders", "x"), false))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("No target topic for payments");
    assertThatThrownBy(() -> TopicRouting.resolve(TWO, null, Map.of(), false))
        .hasMessageContaining("No target topic for orders, payments");
  }

  @Test
  void rejectsMapEntriesForTopicsNotInTheScenario() {
    assertThatThrownBy(
            () ->
                TopicRouting.resolve(
                    TWO, null, Map.of("orders", "a", "payments", "b", "ordrs", "c"), false))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("ordrs, which is not in the scenario");
  }

  @Test
  void rejectsMixingTopicWithMapOrKeepNames() {
    assertThatThrownBy(
            () -> TopicRouting.resolve(List.of("orders"), "t", Map.of("orders", "x"), false))
        .hasMessageContaining("cannot be combined");
    assertThatThrownBy(() -> TopicRouting.resolve(List.of("orders"), "t", Map.of(), true))
        .hasMessageContaining("cannot be combined");
  }

  @Test
  void rejectsEmptyTargetNames() {
    assertThatThrownBy(() -> TopicRouting.resolve(TWO, null, Map.of("orders", " "), true))
        .hasMessageContaining("--topic-map orders needs a topic name");
  }

  @Test
  void reportsTargetsSharedBySeveralSources() {
    assertThat(TopicRouting.sharedTargets(List.of("a", "b", "a", "c", "b")))
        .containsExactly("a", "b");
    assertThat(TopicRouting.sharedTargets(List.of("a", "b"))).isEmpty();
  }
}
