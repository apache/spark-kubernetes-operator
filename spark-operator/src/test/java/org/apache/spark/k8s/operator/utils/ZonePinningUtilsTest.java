/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.spark.k8s.operator.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.apache.spark.k8s.operator.Constants;
import org.apache.spark.k8s.operator.SparkApplication;
import org.apache.spark.k8s.operator.config.SparkOperatorConf;
import org.apache.spark.k8s.operator.spec.RestartConfig;
import org.apache.spark.k8s.operator.spec.RestartPolicy;
import org.apache.spark.k8s.operator.status.ApplicationState;
import org.apache.spark.k8s.operator.status.ApplicationStateSummary;
import org.apache.spark.k8s.operator.status.ApplicationStatus;

class ZonePinningUtilsTest {

  @BeforeEach
  void forgetRecentPins() {
    ZonePinningUtils.forgetRecentPins();
  }

  @AfterEach
  void resetConf() {
    ZonePinningUtils.forgetRecentPins();
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_ZONES, "");
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_SPARK_CONF, "");
    TestUtils.setConfigKey(
        SparkOperatorConf.ZONE_PINNING_TOPOLOGY_KEY, "topology.kubernetes.io/zone");
    TestUtils.setConfigKey(SparkOperatorConf.KUEUE_ENABLED, false);
  }

  @Test
  void notPinnedByDefault() {
    SparkApplication app = app("uid-1", Map.of(), Map.of(), null);
    assertFalse(ZonePinningUtils.needsZone(app));
    assertEquals(Map.of(), ZonePinningUtils.sparkConfOverrides(app));
  }

  @Test
  void needsZoneWhenZonesAreConfiguredOrAnnotated() {
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_ZONES, " us-east-1a, ,us-east-1b ");
    assertEquals(List.of("us-east-1a", "us-east-1b"), ZonePinningUtils.configuredZones());
    assertTrue(ZonePinningUtils.needsZone(app("uid-1", Map.of(), Map.of(), null)));
    // Pinned already
    assertFalse(ZonePinningUtils.needsZone(app("uid-1", Map.of(), Map.of(), "us-east-1a")));

    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_ZONES, "");
    assertTrue(
        ZonePinningUtils.needsZone(
            app("uid-1", Map.of(Constants.ANNOTATION_ZONE, "us-east-1c"), Map.of(), null)));
  }

  @Test
  void kueueQueuedApplicationIsNotPinned() {
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_ZONES, "us-east-1a");
    SparkApplication app = app("uid-1", Map.of(), Map.of(), null);
    app.getMetadata().setLabels(Map.of(Constants.LABEL_QUEUE_NAME, "queue"));
    // The label is ignored while the Kueue integration is disabled
    assertTrue(ZonePinningUtils.needsZone(app));
    TestUtils.setConfigKey(SparkOperatorConf.KUEUE_ENABLED, true);
    assertFalse(ZonePinningUtils.needsZone(app));
  }

  @Test
  void annotationWinsOverConfiguredZones() {
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_ZONES, "us-east-1a");
    SparkApplication app =
        app("uid-1", Map.of(Constants.ANNOTATION_ZONE, " us-east-1c "), Map.of(), null);
    assertEquals("us-east-1c", choose(app, Stream.empty()));
  }

  @Test
  void invalidAnnotationIsRejected() {
    SparkApplication app =
        app("uid-1", Map.of(Constants.ANNOTATION_ZONE, "us east/1a"), Map.of(), null);
    assertThrows(
        IllegalArgumentException.class, () -> choose(app, Stream.empty()));
  }

  @Test
  void choosesZoneWithFewestActiveApplications() {
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_ZONES, "a,b,c");
    SparkApplication app = app("uid-0", Map.of(), Map.of(), null);
    Stream<SparkApplication> others =
        Stream.of(
            app("uid-1", Map.of(), Map.of(), "a"),
            app("uid-2", Map.of(), Map.of(), "a"),
            app("uid-3", Map.of(), Map.of(), "b"),
            terminated(app("uid-4", Map.of(), Map.of(), "c")),
            terminated(app("uid-5", Map.of(), Map.of(), "c")),
            // Not a configured zone, and the application itself, which do not count
            app("uid-6", Map.of(), Map.of(), "d"),
            app("uid-0", Map.of(), Map.of(), "c"),
            app("uid-7", Map.of(), Map.of(), null));
    assertEquals("c", choose(app, others));
  }

  @Test
  void tiesTakeTurns() {
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_ZONES, "a,b");
    assertEquals(
        "a", choose(app("uid-0", Map.of(), Map.of(), null), Stream.empty()));
    // uid-0 is terminated by now, so a and b tie again
    assertEquals(
        "b",
        choose(
            app("uid-1", Map.of(), Map.of(), null),
            Stream.of(terminated(app("uid-0", Map.of(), Map.of(), "a")))));
  }

  @Test
  void applicationsPinnedTogetherSpreadBeforeTheCacheShowsThem() {
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_ZONES, "a,b,c");
    Instant now = Instant.parse("2026-11-20T00:00:00Z");
    Set<String> chosen = new HashSet<>();
    for (int i = 0; i < 3; i++) {
      // The cache shows none of the other pins yet
      chosen.add(
          choose(
              app("uid-" + i, Map.of(), Map.of(), null), Stream.empty(), now));
    }
    assertEquals(Set.of("a", "b", "c"), chosen);
  }

  @Test
  void recentPinIsCountedOnceTheCacheShowsIt() {
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_ZONES, "a,b");
    Instant now = Instant.parse("2026-11-20T00:00:00Z");
    assertEquals(
        "a",
        choose(app("uid-0", Map.of(), Map.of(), null), Stream.empty(), now));
    // The cache shows uid-0 in a now, which is not counted twice, and two in b
    assertEquals(
        "a",
        choose(
            app("uid-1", Map.of(), Map.of(), null),
            Stream.of(
                app("uid-0", Map.of(), Map.of(), "a"),
                app("uid-9", Map.of(), Map.of(), "b"),
                app("uid-8", Map.of(), Map.of(), "b")),
            now));
  }

  @Test
  void recentPinExpires() {
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_ZONES, "a,b");
    Instant now = Instant.parse("2026-11-20T00:00:00Z");
    choose(
        app("uid-0", Map.of(), Map.of(), null),
        Stream.of(app("uid-9", Map.of(), Map.of(), "b")),
        now);
    // uid-0 would tie a with b, but its recent pin has expired
    Instant later = now.plus(ZonePinningUtils.RECENT_PIN_TTL).plusSeconds(1);
    Stream<SparkApplication> others = Stream.of(app("uid-9", Map.of(), Map.of(), "b"));
    assertEquals(
        "a",
        choose(app("uid-1", Map.of(), Map.of(), null), others, later));
  }

  @Test
  void repinningTheSameApplicationDoesNotCountItsOwnRecentPin() {
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_ZONES, "a,b");
    Instant now = Instant.parse("2026-11-20T00:00:00Z");
    SparkApplication app = app("uid-0", Map.of(), Map.of(), null);
    Stream<SparkApplication> others = Stream.of(app("uid-9", Map.of(), Map.of(), "b"));
    assertEquals("a", choose(app, others, now));
    // E.g. after a failed status update
    assertEquals(
        "a",
        choose(
            app, Stream.of(app("uid-9", Map.of(), Map.of(), "b")), now));
  }

  @Test
  void noZoneToChooseLeavesTheApplicationUnpinned() {
    // E.g. after the zones were emptied by a dynamic config refresh
    SparkApplication app = app("uid-1", Map.of(), Map.of(), null);
    assertEquals(Optional.empty(), ZonePinningUtils.chooseZone(app, Stream.empty()));
    assertEquals(0, ZonePinningUtils.recentPinCount());
  }

  @Test
  void suspendedApplicationsDoNotCount() {
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_ZONES, "a,b");
    Stream<SparkApplication> others =
        Stream.of(
            suspended(app("uid-1", Map.of(), Map.of(), "a")),
            suspended(app("uid-2", Map.of(), Map.of(), "a")),
            app("uid-3", Map.of(), Map.of(), "b"));
    assertEquals("a", choose(app("uid-0", Map.of(), Map.of(), null), others));
  }

  @Test
  void annotationOnlyModeExpiresRecentPins() {
    Instant now = Instant.parse("2026-11-20T00:00:00Z");
    for (int i = 0; i < 3; i++) {
      choose(
          app("uid-" + i, Map.of(Constants.ANNOTATION_ZONE, "a"), Map.of(), null),
          Stream.empty(),
          now);
    }
    assertEquals(3, ZonePinningUtils.recentPinCount());
    choose(
        app("uid-9", Map.of(Constants.ANNOTATION_ZONE, "a"), Map.of(), null),
        Stream.empty(),
        now.plus(ZonePinningUtils.RECENT_PIN_TTL).plusSeconds(1));
    assertEquals(1, ZonePinningUtils.recentPinCount());
  }

  @Test
  void recentPinOfANewAttemptSurvivesAStaleCache() {
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_ZONES, "a,b");
    Instant now = Instant.parse("2026-11-20T00:00:00Z");
    SparkApplication restarted = restarted(app("uid-0", Map.of(), Map.of(), null));
    // Its previous attempt, which the cache still shows, was pinned to a
    SparkApplication stale = app("uid-0", Map.of(), Map.of(), "a");
    assertEquals(
        "b",
        choose(restarted, Stream.of(app("uid-9", Map.of(), Map.of(), "a")), now));
    // uid-0 counts in b, where it is pinned now, not in a, where the cache shows it
    assertEquals(
        "a",
        choose(
            app("uid-1", Map.of(), Map.of(), null),
            Stream.of(stale, app("uid-8", Map.of(), Map.of(), "b")),
            now));
    assertEquals(2, ZonePinningUtils.recentPinCount());
    // Once the cache shows the new attempt, the recent pin is forgotten
    SparkApplication shown = restarted(app("uid-0", Map.of(), Map.of(), null));
    shown.setStatus(shown.getStatus().pinCurrentAttemptToZone("b"));
    choose(app("uid-2", Map.of(), Map.of(), null), Stream.of(shown), now);
    assertEquals(2, ZonePinningUtils.recentPinCount());
  }

  @Test
  void applicationSelectingItsZoneIsPinnedToIt() {
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_ZONES, "a,b");
    Stream<SparkApplication> loadedB = Stream.of(app("uid-9", Map.of(), Map.of(), "b"));
    String key = "topology.kubernetes.io/zone";
    assertEquals(
        "b",
        choose(
            app("uid-0", Map.of(), Map.of("spark.kubernetes.node.selector." + key, "b"), null),
            loadedB));
    assertEquals(
        "b",
        choose(
            app(
                "uid-1",
                Map.of(),
                Map.of("spark.kubernetes.driver.node.selector." + key, "b"),
                null),
            Stream.empty()));
    // A role-specific selector wins over the one for both roles
    assertEquals(
        "b",
        choose(
            app(
                "uid-2",
                Map.of(),
                Map.of(
                    "spark.kubernetes.node.selector." + key, "a",
                    "spark.kubernetes.driver.node.selector." + key, "b",
                    "spark.kubernetes.executor.node.selector." + key, "b"),
                null),
            Stream.empty()));
    // The annotation wins
    assertEquals(
        "a",
        choose(
            app(
                "uid-3",
                Map.of(Constants.ANNOTATION_ZONE, "a"),
                Map.of("spark.kubernetes.node.selector." + key, "b"),
                null),
            Stream.empty()));
    // Different zones for the driver and the executors are not pinned
    assertEquals(
        Optional.empty(),
        ZonePinningUtils.chooseZone(
            app(
                "uid-4",
                Map.of(),
                Map.of(
                    "spark.kubernetes.driver.node.selector." + key, "a",
                    "spark.kubernetes.executor.node.selector." + key, "b"),
                null),
            Stream.empty()));
  }

  @Test
  void applicationSelectingItsZoneIsNotPinnedByDefault() {
    SparkApplication app =
        app(
            "uid-0",
            Map.of(),
            Map.of("spark.kubernetes.node.selector.topology.kubernetes.io/zone", "b"),
            null);
    assertFalse(ZonePinningUtils.needsZone(app));
  }

  @Test
  void invalidConfigurationIsRejected() {
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_ZONES, "us-east-1a;us-east-1b");
    SparkApplication app = app("uid-0", Map.of(), Map.of(), null);
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> choose(app, Stream.empty()));
    assertTrue(e.getMessage().contains(SparkOperatorConf.ZONE_PINNING_ZONES.getKey()));

    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_ZONES, "us-east-1a");
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_TOPOLOGY_KEY, "not a/valid/key");
    e = assertThrows(IllegalArgumentException.class, () -> choose(app, Stream.empty()));
    assertTrue(e.getMessage().contains(SparkOperatorConf.ZONE_PINNING_TOPOLOGY_KEY.getKey()));
    assertEquals(0, ZonePinningUtils.recentPinCount());
  }

  @Test
  void separatorsAloneTurnTheOptionsOff() {
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_ZONES, ",");
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_SPARK_CONF, ";");
    assertEquals(List.of(), ZonePinningUtils.configuredZones());
    assertEquals(Map.of(), ZonePinningUtils.configuredSparkConf());
    assertFalse(ZonePinningUtils.needsZone(app("uid-0", Map.of(), Map.of(), null)));
  }

  @Test
  void annotationIsIgnoredForQueuedApplication() {
    SparkApplication app =
        app("uid-0", Map.of(Constants.ANNOTATION_ZONE, "a"), Map.of(), null);
    app.getMetadata().setLabels(Map.of(Constants.LABEL_QUEUE_NAME, "queue"));
    assertFalse(ZonePinningUtils.isAnnotationIgnored(app));
    TestUtils.setConfigKey(SparkOperatorConf.KUEUE_ENABLED, true);
    assertTrue(ZonePinningUtils.isAnnotationIgnored(app));
    assertFalse(ZonePinningUtils.needsZone(app));
  }

  @Test
  void pinnedAttemptGetsNodeSelectorsAndZoneConf() {
    TestUtils.setConfigKey(
        SparkOperatorConf.ZONE_PINNING_SPARK_CONF,
        " spark.celeborn.tags.tagsExpr = az-{zone} ; malformed ; =x ; spark.user.set=keep-{zone}");
    SparkApplication app =
        app("uid-1", Map.of(), Map.of("spark.user.set", "mine"), "us-east-1b");
    assertEquals(
        Map.of(
            "spark.kubernetes.driver.node.selector.topology.kubernetes.io/zone", "us-east-1b",
            "spark.kubernetes.executor.node.selector.topology.kubernetes.io/zone", "us-east-1b",
            "spark.celeborn.tags.tagsExpr", "az-us-east-1b"),
        ZonePinningUtils.sparkConfOverrides(app));
  }

  @Test
  void topologyKeyIsConfigurable() {
    TestUtils.setConfigKey(SparkOperatorConf.ZONE_PINNING_TOPOLOGY_KEY, "example.com/zone");
    SparkApplication app = app("uid-1", Map.of(), Map.of(), "z1");
    assertEquals(
        Map.of(
            "spark.kubernetes.driver.node.selector.example.com/zone", "z1",
            "spark.kubernetes.executor.node.selector.example.com/zone", "z1"),
        ZonePinningUtils.sparkConfOverrides(app));
  }

  private static String choose(SparkApplication app, Stream<SparkApplication> others) {
    return ZonePinningUtils.chooseZone(app, others).orElseThrow();
  }

  private static String choose(
      SparkApplication app, Stream<SparkApplication> others, Instant now) {
    return ZonePinningUtils.chooseZone(app, others, now).orElseThrow();
  }

  private static SparkApplication app(
      String uid, Map<String, String> annotations, Map<String, String> sparkConf, String zone) {
    SparkApplication app = new SparkApplication();
    app.setMetadata(
        new ObjectMetaBuilder()
            .withName("app-" + uid)
            .withNamespace("default")
            .withUid(uid)
            .withAnnotations(new HashMap<>(annotations))
            .build());
    app.getSpec().setSparkConf(new HashMap<>(sparkConf));
    ApplicationStatus status = new ApplicationStatus();
    app.setStatus(zone == null ? status : status.pinCurrentAttemptToZone(zone));
    return app;
  }

  private static SparkApplication suspended(SparkApplication app) {
    app.setStatus(
        app.getStatus()
            .appendNewState(new ApplicationState(ApplicationStateSummary.Suspended, "")));
    return app;
  }

  /** Moves the application to its next attempt, which is not pinned. */
  private static SparkApplication restarted(SparkApplication app) {
    RestartConfig restartConfig = new RestartConfig();
    restartConfig.setRestartPolicy(RestartPolicy.Always);
    restartConfig.setMaxRestartAttempts(3L);
    app.setStatus(
        app.getStatus()
            .appendNewState(new ApplicationState(ApplicationStateSummary.Succeeded, ""))
            .terminateOrRestart(restartConfig, "restart", false));
    return app;
  }

  private static SparkApplication terminated(SparkApplication app) {
    app.setStatus(
        app.getStatus()
            .appendNewState(new ApplicationState(ApplicationStateSummary.ResourceReleased, "")));
    return app;
  }
}
