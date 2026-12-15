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

import static org.apache.spark.k8s.operator.config.SparkOperatorConf.KUEUE_ENABLED;
import static org.apache.spark.k8s.operator.config.SparkOperatorConf.ZONE_PINNING_SPARK_CONF;
import static org.apache.spark.k8s.operator.config.SparkOperatorConf.ZONE_PINNING_TOPOLOGY_KEY;
import static org.apache.spark.k8s.operator.config.SparkOperatorConf.ZONE_PINNING_ZONES;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.spark.k8s.operator.Constants;
import org.apache.spark.k8s.operator.SparkApplication;
import org.apache.spark.k8s.operator.kueue.KueueWorkloadFactory;
import org.apache.spark.k8s.operator.status.ApplicationStateSummary;
import org.apache.spark.k8s.operator.status.ApplicationStatus;

/**
 * Pins each attempt of a SparkApplication to a single topology zone, so that the traffic between
 * its driver, its executors and a zone-aware remote shuffle service stays within the zone.
 *
 * <p>The zone is chosen once per attempt, before the driver is requested, and recorded in the
 * attempt info of the status, so that a resource spec which is built again for the same attempt,
 * e.g. after a failed status update, gets the same zone. A restarted or resumed attempt chooses
 * again.
 */
public final class ZonePinningUtils {

  /** The placeholder for the zone in the values of the pinned Spark configurations. */
  public static final String ZONE_PLACEHOLDER = "{zone}";

  private static final String NODE_SELECTOR_PREFIX = "spark.kubernetes.node.selector.";
  private static final String DRIVER_NODE_SELECTOR_PREFIX =
      "spark.kubernetes.driver.node.selector.";
  private static final String EXECUTOR_NODE_SELECTOR_PREFIX =
      "spark.kubernetes.executor.node.selector.";

  // A Kubernetes label value, which a node selector requires.
  private static final Pattern LABEL_VALUE =
      Pattern.compile("([A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?)");

  // A Kubernetes label key: an optional DNS subdomain prefix and '/', and a name.
  private static final Pattern LABEL_KEY =
      Pattern.compile(
          "([a-z0-9]([-a-z0-9]*[a-z0-9])?(\\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*/)?"
              + "[A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?");

  private static final int MAX_LABEL_KEY_PREFIX_LENGTH = 253;

  /** How long a zone chosen by this operator counts before the informer cache shows it. */
  static final Duration RECENT_PIN_TTL = Duration.ofSeconds(60);

  // Zones chosen by this operator by the uid of the application, counted until the cache shows
  // them, so that applications which are pinned at the same time spread over the zones.
  private static final Map<String, RecentPin> RECENT_PINS = new ConcurrentHashMap<>();

  // Takes turns among the least loaded zones.
  private static final AtomicLong TIE_BREAKER = new AtomicLong();

  // Makes counting, choosing and remembering a zone atomic across concurrent reconciles.
  private static final Object CHOOSE_LOCK = new Object();

  private record RecentPin(String zone, long attemptId, Instant pinnedAt) {}

  private ZonePinningUtils() {}

  /**
   * Returns the zone which the current attempt of the application is pinned to.
   *
   * @param app The SparkApplication.
   * @return The zone, or empty if the current attempt is not pinned.
   */
  public static Optional<String> currentAttemptZone(final SparkApplication app) {
    ApplicationStatus status = app.getStatus();
    if (status == null || status.getCurrentAttemptSummary() == null) {
      return Optional.empty();
    }
    return Optional.ofNullable(status.getCurrentAttemptSummary().getAttemptInfo().getZone())
        .filter(StringUtils::isNotEmpty);
  }

  /**
   * Returns the zones which applications without the zone annotation are pinned to.
   *
   * @return The zones in the configured order, without blanks and duplicates.
   */
  public static List<String> configuredZones() {
    return Arrays.stream(ZONE_PINNING_ZONES.getValue().split(","))
        .map(String::trim)
        .filter(StringUtils::isNotEmpty)
        .distinct()
        .toList();
  }

  /**
   * Checks whether the current attempt of the application is to be pinned to a zone. It is, unless
   * it is pinned already or queued through Kueue, which owns the placement of a queued application,
   * if it has the zone annotation or zones are configured.
   *
   * @param app The SparkApplication.
   * @return True if a zone is to be chosen for the current attempt.
   */
  public static boolean needsZone(final SparkApplication app) {
    if (currentAttemptZone(app).isPresent() || isQueued(app)) {
      return false;
    }
    return annotatedZone(app).isPresent() || !configuredZones().isEmpty();
  }

  /**
   * Checks whether the zone annotation of the application is ignored, since the application is
   * queued through Kueue, which owns the placement of a queued application.
   *
   * @param app The SparkApplication.
   * @return True if the application has the zone annotation and is queued through Kueue.
   */
  public static boolean isAnnotationIgnored(final SparkApplication app) {
    return isQueued(app) && annotatedZone(app).isPresent();
  }

  /**
   * Chooses the zone of the current attempt of the application. The zone annotation wins. Next
   * comes the zone which the application selects itself, with a node selector on the topology key
   * in its sparkConf. Otherwise, it is the configured zone with the fewest other applications
   * which are not terminated or suspended and whose current attempt is pinned to it, counting the
   * zones which this operator chose recently and the cache does not show yet. Ties are broken by
   * taking turns, so that applications which are submitted together spread over the tied zones.
   *
   * @param app The SparkApplication.
   * @param otherApps The applications known to the operator, which may include the given one.
   * @return The zone, or empty if there is none to pin to: no zone is configured and the
   *     application has no annotation, or its driver and executors select different zones.
   * @throws IllegalArgumentException if the annotation, the zone which the application selects,
   *     a configured zone or the topology key is not valid.
   */
  public static Optional<String> chooseZone(
      final SparkApplication app, final Stream<SparkApplication> otherApps) {
    return chooseZone(app, otherApps, Instant.now());
  }

  static Optional<String> chooseZone(
      final SparkApplication app, final Stream<SparkApplication> otherApps, final Instant now) {
    String topologyKey = topologyKey();
    if (!isValidLabelKey(topologyKey)) {
      throw new IllegalArgumentException(
          ZONE_PINNING_TOPOLOGY_KEY.getKey()
              + " must be a valid label key, but is: "
              + topologyKey);
    }
    synchronized (CHOOSE_LOCK) {
      // On every path, so that the pins of the annotation-only mode expire as well
      RECENT_PINS.values().removeIf(pin -> pin.pinnedAt().plus(RECENT_PIN_TTL).isBefore(now));
      Optional<String> requested = annotatedZone(app);
      if (requested.isPresent()) {
        checkLabelValue(requested.get(), "Annotation " + Constants.ANNOTATION_ZONE);
        rememberPin(app, requested.get(), now);
        return requested;
      }
      Set<String> selected = selectedZones(app, topologyKey);
      if (selected.size() > 1) {
        return Optional.empty();
      }
      if (selected.size() == 1) {
        String zone = selected.iterator().next();
        checkLabelValue(zone, "The node selector on " + topologyKey + " in sparkConf");
        rememberPin(app, zone, now);
        return Optional.of(zone);
      }
      List<String> zones = configuredZones();
      if (zones.isEmpty()) {
        return Optional.empty();
      }
      zones.forEach(zone -> checkLabelValue(zone, "Each zone of " + ZONE_PINNING_ZONES.getKey()));
      String zone = leastLoadedZone(app, zones, otherApps, now);
      rememberPin(app, zone, now);
      return Optional.of(zone);
    }
  }

  private static String leastLoadedZone(
      final SparkApplication app,
      final List<String> zones,
      final Stream<SparkApplication> otherApps,
      final Instant now) {
    String uid = app.getMetadata().getUid();
    // The zone and the attempt of each other application which the cache shows pinned
    Map<String, RecentPin> cachedPins = new HashMap<>();
    Set<String> activeCachedPins = new HashSet<>();
    otherApps
        .filter(other -> !Objects.equals(uid, other.getMetadata().getUid()))
        .forEach(
            other ->
                currentAttemptZone(other)
                    .ifPresent(
                        zone -> {
                          String otherUid = other.getMetadata().getUid();
                          cachedPins.put(otherUid, new RecentPin(zone, attemptId(other), now));
                          if (isActive(other)) {
                            activeCachedPins.add(otherUid);
                          }
                        }));
    // A recent pin is forgotten once the cache shows its attempt or a later one pinned, so that
    // the cache, rather than both, counts it then.
    RECENT_PINS
        .entrySet()
        .removeIf(
            entry -> {
              RecentPin cached = cachedPins.get(entry.getKey());
              return cached != null && cached.attemptId() >= entry.getValue().attemptId();
            });
    Map<String, Long> pinned = new HashMap<>();
    activeCachedPins.stream()
        .filter(otherUid -> !RECENT_PINS.containsKey(otherUid))
        .forEach(otherUid -> pinned.merge(cachedPins.get(otherUid).zone(), 1L, Long::sum));
    RECENT_PINS.forEach(
        (otherUid, pin) -> {
          if (!Objects.equals(uid, otherUid)) {
            pinned.merge(pin.zone(), 1L, Long::sum);
          }
        });
    long fewest = zones.stream().mapToLong(zone -> pinned.getOrDefault(zone, 0L)).min().orElse(0L);
    List<String> leastLoaded =
        zones.stream().filter(zone -> pinned.getOrDefault(zone, 0L) == fewest).toList();
    int index = (int) Math.floorMod(TIE_BREAKER.getAndIncrement(), (long) leastLoaded.size());
    return leastLoaded.get(index);
  }

  /** Forgets the zones chosen recently, for tests. */
  static void forgetRecentPins() {
    RECENT_PINS.clear();
    TIE_BREAKER.set(0);
  }

  /** Returns the number of the zones chosen recently which are remembered, for tests. */
  static int recentPinCount() {
    return RECENT_PINS.size();
  }

  private static void rememberPin(
      final SparkApplication app, final String zone, final Instant now) {
    String uid = app.getMetadata().getUid();
    if (uid != null) {
      RECENT_PINS.put(uid, new RecentPin(zone, attemptId(app), now));
    }
  }

  /**
   * Returns the Spark configurations which pin the driver and the executors of the current attempt
   * to its zone: a node selector on the configured topology key for each, and the configured
   * zone-dependent configurations which the application does not set itself.
   *
   * @param app The SparkApplication.
   * @return The configurations, or an empty map if the current attempt is not pinned.
   */
  public static Map<String, String> sparkConfOverrides(final SparkApplication app) {
    Optional<String> zone = currentAttemptZone(app);
    if (zone.isEmpty()) {
      return Map.of();
    }
    Map<String, String> overrides = new HashMap<>();
    String topologyKey = topologyKey();
    overrides.put(DRIVER_NODE_SELECTOR_PREFIX + topologyKey, zone.get());
    overrides.put(EXECUTOR_NODE_SELECTOR_PREFIX + topologyKey, zone.get());
    Map<String, String> appConf = app.getSpec().getSparkConf();
    configuredSparkConf()
        .forEach(
            (key, template) -> {
              if (appConf == null || !appConf.containsKey(key)) {
                overrides.put(key, template.replace(ZONE_PLACEHOLDER, zone.get()));
              }
            });
    return overrides;
  }

  /**
   * Parses the configured zone-dependent Spark configurations.
   *
   * @return The value templates by the configuration key, in the configured order. An entry
   *     without a key or a '=' is ignored.
   */
  static Map<String, String> configuredSparkConf() {
    Map<String, String> conf = new LinkedHashMap<>();
    for (String entry : ZONE_PINNING_SPARK_CONF.getValue().split(";")) {
      int separator = entry.indexOf('=');
      if (separator <= 0) {
        continue;
      }
      String key = entry.substring(0, separator).trim();
      if (StringUtils.isNotEmpty(key)) {
        conf.put(key, entry.substring(separator + 1).trim());
      }
    }
    return conf;
  }

  private static String topologyKey() {
    return ZONE_PINNING_TOPOLOGY_KEY.getValue().trim();
  }

  private static boolean isQueued(final SparkApplication app) {
    return KUEUE_ENABLED.getValue() && KueueWorkloadFactory.hasQueueName(app);
  }

  private static Optional<String> annotatedZone(final SparkApplication app) {
    Map<String, String> annotations = app.getMetadata().getAnnotations();
    if (annotations == null) {
      return Optional.empty();
    }
    return Optional.ofNullable(annotations.get(Constants.ANNOTATION_ZONE))
        .map(String::trim)
        .filter(StringUtils::isNotEmpty);
  }

  /**
   * Returns the zones which the driver and the executors of the application select themselves,
   * with a node selector on the topology key in its sparkConf. Like Spark, a role-specific selector
   * wins over the one for both roles.
   *
   * @return The distinct zones, empty if the application selects none.
   */
  private static Set<String> selectedZones(final SparkApplication app, final String topologyKey) {
    Map<String, String> conf = app.getSpec().getSparkConf();
    if (conf == null) {
      return Set.of();
    }
    String both = conf.get(NODE_SELECTOR_PREFIX + topologyKey);
    return Stream.of(
            conf.getOrDefault(DRIVER_NODE_SELECTOR_PREFIX + topologyKey, both),
            conf.getOrDefault(EXECUTOR_NODE_SELECTOR_PREFIX + topologyKey, both))
        .filter(Objects::nonNull)
        .map(String::trim)
        .collect(Collectors.toSet());
  }

  private static void checkLabelValue(final String zone, final String source) {
    if (!LABEL_VALUE.matcher(zone).matches()) {
      throw new IllegalArgumentException(
          source + " must be a valid label value, but is: " + zone);
    }
  }

  private static boolean isValidLabelKey(final String key) {
    int slash = key.indexOf('/');
    return LABEL_KEY.matcher(key).matches() && slash <= MAX_LABEL_KEY_PREFIX_LENGTH;
  }

  private static long attemptId(final SparkApplication app) {
    ApplicationStatus status = app.getStatus();
    if (status == null || status.getCurrentAttemptSummary() == null) {
      return 0L;
    }
    return status.getCurrentAttemptSummary().getAttemptInfo().getId();
  }

  /** An application whose driver and executors are running or about to, not released. */
  private static boolean isActive(final SparkApplication app) {
    ApplicationStatus status = app.getStatus();
    if (status == null
        || status.getCurrentState() == null
        || status.getCurrentState().getCurrentStateSummary() == null) {
      return false;
    }
    ApplicationStateSummary summary = status.getCurrentState().getCurrentStateSummary();
    return !summary.isTerminated() && summary != ApplicationStateSummary.Suspended;
  }
}
