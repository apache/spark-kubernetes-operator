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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;

import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.apache.spark.k8s.operator.Constants;
import org.apache.spark.k8s.operator.SparkApplication;
import org.apache.spark.k8s.operator.spec.RestartConfig;
import org.apache.spark.k8s.operator.spec.RestartPolicy;
import org.apache.spark.k8s.operator.status.ApplicationState;
import org.apache.spark.k8s.operator.status.ApplicationStateSummary;
import org.apache.spark.k8s.operator.status.ApplicationStatus;
import org.apache.spark.k8s.operator.status.ExecutorState;

class ExecutorStateUtilsTest {
  private static final String APP_UID = "app-uid";
  private static final String DRIVER_UID = "driver-uid";
  private static final String APP_CREATED = "2026-12-01T10:00:00Z";

  private SparkApplication app;

  @BeforeEach
  void setUp() {
    app = TestUtils.createMockApp("default");
    app.getMetadata().setUid(APP_UID);
    app.getMetadata().setCreationTimestamp(APP_CREATED);
    ApplicationStatus submitted = new ApplicationStatus();
    // The attempt starts when the application is submitted, see ExecutorStateUtils#attemptStart
    submitted.getCurrentState().setLastTransitionTime(APP_CREATED);
    app.setStatus(
        submitted.appendNewState(new ApplicationState(ApplicationStateSummary.RunningHealthy, "")));
  }

  private static Pod executorPod(String name, String appId, String executorId, String phase) {
    PodBuilder builder =
        new PodBuilder()
            .withNewMetadata()
            .withName(name)
            .addToLabels(Constants.LABEL_SPARK_ROLE_NAME, Constants.LABEL_SPARK_ROLE_EXECUTOR_VALUE)
            .addToLabels(Constants.LABEL_SPARK_APP_ID, appId)
            .endMetadata();
    if (executorId != null) {
      builder
          .editMetadata()
          .addToLabels(Constants.LABEL_SPARK_EXECUTOR_ID, executorId)
          .endMetadata();
    }
    if (phase != null) {
      builder.withNewStatus().withPhase(phase).endStatus();
    }
    return builder.build();
  }

  private Pod currentExecutorPod(String name, String executorId, String phase) {
    return executorPod(name, ExecutorStateUtils.currentAttemptAppId(app), executorId, phase);
  }

  private static OwnerReference ownerReference(String uid) {
    return new OwnerReferenceBuilder().withUid(uid).withName("owner").build();
  }

  private static Pod driverPod(String uid, String appId, String ownerUid, String created) {
    return new PodBuilder()
        .withNewMetadata()
        .withName("driver-" + uid)
        .withUid(uid)
        .withCreationTimestamp(created)
        .addToLabels(Constants.LABEL_SPARK_ROLE_NAME, Constants.LABEL_SPARK_ROLE_DRIVER_VALUE)
        .addToLabels(Constants.LABEL_SPARK_APP_ID, appId)
        .withOwnerReferences(ownerReference(ownerUid))
        .endMetadata()
        .build();
  }

  private static Pod ownedBy(Pod pod, String ownerUid, String created) {
    return new PodBuilder(pod)
        .editMetadata()
        .withOwnerReferences(ownerReference(ownerUid))
        .withCreationTimestamp(created)
        .endMetadata()
        .build();
  }

  private void setState(ApplicationStateSummary state, Map<String, ExecutorState> executors) {
    app.setStatus(
        app.getStatus()
            .appendNewState(new ApplicationState(state, ""))
            .withExecutorState(executors));
  }

  @Test
  void fromPodPhaseMapsEachPhase() {
    assertEquals(ExecutorState.PENDING,
        ExecutorStateUtils.fromPodPhase(executorPod("e", "a", "1", "Pending")));
    assertEquals(ExecutorState.RUNNING,
        ExecutorStateUtils.fromPodPhase(executorPod("e", "a", "1", "Running")));
    assertEquals(ExecutorState.COMPLETED,
        ExecutorStateUtils.fromPodPhase(executorPod("e", "a", "1", "Succeeded")));
    assertEquals(ExecutorState.FAILED,
        ExecutorStateUtils.fromPodPhase(executorPod("e", "a", "1", "Failed")));
    assertEquals(ExecutorState.UNKNOWN,
        ExecutorStateUtils.fromPodPhase(executorPod("e", "a", "1", "Unknown")));
    assertEquals(ExecutorState.UNKNOWN,
        ExecutorStateUtils.fromPodPhase(executorPod("e", "a", "1", null)));
  }

  @Test
  void currentAttemptAppIdFollowsTheAttempt() {
    assertEquals("sentinel-0", ExecutorStateUtils.currentAttemptAppId(app));
    RestartConfig restartConfig = new RestartConfig();
    restartConfig.setRestartPolicy(RestartPolicy.Always);
    restartConfig.setMaxRestartAttempts(1L);
    app.setStatus(
        app.getStatus()
            .appendNewState(new ApplicationState(ApplicationStateSummary.Failed, ""))
            .terminateOrRestart(restartConfig, "", false));
    assertEquals("sentinel-1", ExecutorStateUtils.currentAttemptAppId(app));
    app.getSpec().getSparkConf().put("spark.app.id", "configured");
    assertEquals("configured", ExecutorStateUtils.currentAttemptAppId(app));
  }

  @Test
  void observeRecordsTheExecutorsOfTheCurrentAttempt() {
    SortedMap<String, ExecutorState> executorState =
        ExecutorStateUtils.observe(
            app,
            List.of(
                currentExecutorPod("app-exec-1", "1", "Running"),
                currentExecutorPod("app-exec-2", "2", "Pending")),
            1000);
    assertEquals(
        Map.of("app-exec-1", ExecutorState.RUNNING, "app-exec-2", ExecutorState.PENDING),
        executorState);
  }

  @Test
  void observeKeepsRecordingNewExecutorsOfALongRunningApplication() {
    // The ids of a long-running application pass the limit, unlike with an id-based limit
    setState(
        ApplicationStateSummary.RunningHealthy,
        Map.of(
            "app-exec-1", ExecutorState.COMPLETED,
            "app-exec-2", ExecutorState.FAILED,
            "app-exec-3", ExecutorState.RUNNING));
    assertEquals(
        Map.of(
            "app-exec-2", ExecutorState.FAILED,
            "app-exec-3", ExecutorState.RUNNING,
            "app-exec-1001", ExecutorState.PENDING),
        ExecutorStateUtils.observe(
            app,
            List.of(
                currentExecutorPod("app-exec-3", "3", "Running"),
                currentExecutorPod("app-exec-1001", "1001", "Pending")),
            3));
  }

  @Test
  void observeIsStableAcrossReconciliationsAtTheLimit() {
    List<Pod> pods =
        List.of(
            currentExecutorPod("app-exec-1", "1", "Running"),
            currentExecutorPod("app-exec-2", "2", "Running"),
            currentExecutorPod("app-exec-3", "3", "Running"));
    SortedMap<String, ExecutorState> first = ExecutorStateUtils.observe(app, pods, 2);
    setState(ApplicationStateSummary.RunningHealthy, first);
    assertEquals(first, ExecutorStateUtils.observe(app, pods, 2));
    assertEquals(List.of("app-exec-1", "app-exec-2"), List.copyOf(first.keySet()));
  }

  @Test
  void enforceCapEvictsTheExecutorsWhichAreGoneOldestFirst() {
    SortedMap<String, ExecutorState> executorState =
        new TreeMap<>(
            Map.of(
                "app-exec-9", ExecutorState.COMPLETED,
                "app-exec-10", ExecutorState.UNKNOWN,
                "app-exec-11", ExecutorState.FAILED,
                "app-exec-12", ExecutorState.RUNNING,
                "app-exec-13", ExecutorState.PENDING));
    assertEquals(0, ExecutorStateUtils.enforceCap(executorState, 3));
    // By executor id, so app-exec-9 is older than app-exec-10, unlike by name
    assertEquals(
        Map.of(
            "app-exec-11", ExecutorState.FAILED,
            "app-exec-12", ExecutorState.RUNNING,
            "app-exec-13", ExecutorState.PENDING),
        executorState);
  }

  @Test
  void enforceCapDropsTheNewestLiveExecutorsWhenTheyExceedTheLimit() {
    SortedMap<String, ExecutorState> executorState =
        new TreeMap<>(
            Map.of(
                "app-exec-1", ExecutorState.RUNNING,
                "app-exec-2", ExecutorState.RUNNING,
                "app-exec-3", ExecutorState.PENDING,
                "app-exec-4", ExecutorState.COMPLETED));
    assertEquals(1, ExecutorStateUtils.enforceCap(executorState, 2));
    assertEquals(
        Map.of("app-exec-1", ExecutorState.RUNNING, "app-exec-2", ExecutorState.RUNNING),
        executorState);
  }

  @Test
  void enforceCapKeepsTheLiveExecutorsWhenEvictingTheGoneOnesIsEnough() {
    SortedMap<String, ExecutorState> executorState =
        new TreeMap<>(
            Map.of(
                "app-exec-1", ExecutorState.RUNNING,
                "app-exec-2", ExecutorState.PENDING,
                "app-exec-3", ExecutorState.COMPLETED));
    assertEquals(0, ExecutorStateUtils.enforceCap(executorState, 2));
    assertEquals(
        Map.of("app-exec-1", ExecutorState.RUNNING, "app-exec-2", ExecutorState.PENDING),
        executorState);
  }

  @Test
  void enforceCapBreaksTiesByName() {
    SortedMap<String, ExecutorState> executorState =
        new TreeMap<>(Map.of("exec-b", ExecutorState.COMPLETED, "exec-a", ExecutorState.FAILED));
    assertEquals(0, ExecutorStateUtils.enforceCap(executorState, 1));
    assertEquals(Map.of("exec-b", ExecutorState.COMPLETED), executorState);
  }

  @Test
  void enforceCapDoesNothingWithinTheLimit() {
    Map<String, ExecutorState> executors =
        Map.of("app-exec-1", ExecutorState.COMPLETED, "app-exec-2", ExecutorState.RUNNING);
    for (int limit : new int[] {2, 3}) {
      SortedMap<String, ExecutorState> executorState = new TreeMap<>(executors);
      assertEquals(0, ExecutorStateUtils.enforceCap(executorState, limit));
      assertEquals(executors, executorState);
    }
  }

  @Test
  void theLimitOfTheExecutorStatesIsBounded() {
    int limit = ExecutorStateUtils.MAX_TRACKED_EXECUTOR_PER_APP_LIMIT;
    assertEquals(1, ExecutorStateUtils.effectiveMaxTrackedExecutorPerApp(1));
    assertEquals(1000, ExecutorStateUtils.effectiveMaxTrackedExecutorPerApp(1000));
    assertEquals(limit, ExecutorStateUtils.effectiveMaxTrackedExecutorPerApp(limit));
    assertEquals(limit, ExecutorStateUtils.effectiveMaxTrackedExecutorPerApp(limit + 1));
    assertEquals(limit, ExecutorStateUtils.effectiveMaxTrackedExecutorPerApp(Integer.MAX_VALUE));
    // A non-positive value, which used to record every executor, records as many as possible
    assertEquals(limit, ExecutorStateUtils.effectiveMaxTrackedExecutorPerApp(0));
    assertEquals(limit, ExecutorStateUtils.effectiveMaxTrackedExecutorPerApp(-1));
  }

  @Test
  void executorIdFromPodNameReadsTheTrailingDigits() {
    assertEquals(12L, ExecutorStateUtils.executorIdFromPodName("pi-0-exec-12"));
    assertEquals(0L, ExecutorStateUtils.executorIdFromPodName("exec-a"));
    assertEquals(0L, ExecutorStateUtils.executorIdFromPodName(""));
    assertEquals(
        Long.MAX_VALUE, ExecutorStateUtils.executorIdFromPodName("exec-99999999999999999999"));
  }

  private static DeletedExecutorPods.DeletedExecutor deleted(
      String podName, String appId, String driverUid, String created, ExecutorState state) {
    return new DeletedExecutorPods.DeletedExecutor(
        podName,
        appId,
        List.of(ownerReference(driverUid)),
        Instant.parse(created),
        state,
        Instant.parse("2026-12-01T11:00:00Z"));
  }

  private DeletedExecutorPods.DeletedExecutor deleted(String podName, ExecutorState state) {
    return deleted(
        podName,
        ExecutorStateUtils.currentAttemptAppId(app),
        DRIVER_UID,
        "2026-12-01T10:00:10Z",
        state);
  }

  @Test
  void observeRecordsTheFinalStateOfADeletedExecutorRatherThanUnknown() {
    setState(
        ApplicationStateSummary.RunningHealthy,
        Map.of("app-exec-1", ExecutorState.RUNNING, "app-exec-2", ExecutorState.PENDING));
    assertEquals(
        Map.of(
            "app-exec-1", ExecutorState.COMPLETED,
            "app-exec-2", ExecutorState.FAILED,
            // Created and deleted between two reconciliations
            "app-exec-3", ExecutorState.FAILED),
        ExecutorStateUtils.observe(
            app,
            List.of(),
            List.of(
                deleted("app-exec-1", ExecutorState.COMPLETED),
                deleted("app-exec-2", ExecutorState.FAILED),
                deleted("app-exec-3", ExecutorState.FAILED)),
            1000));
  }

  @Test
  void observeKeepsAFailedDeletedExecutorAfterTheApplicationSucceeded() {
    // Without the final state of its pod, a missing executor is COMPLETED after the success
    setState(ApplicationStateSummary.Succeeded, Map.of("app-exec-1", ExecutorState.PENDING));
    assertEquals(
        Map.of("app-exec-1", ExecutorState.FAILED),
        ExecutorStateUtils.observe(
            app, List.of(), List.of(deleted("app-exec-1", ExecutorState.FAILED)), 1000));
  }

  @Test
  void theDeletedExecutorsOfTheCurrentAttemptAreThoseItsDriverOwned() {
    Pod driver = driverPod(DRIVER_UID, "sentinel-0", APP_UID, "2026-12-01T10:00:05Z");
    ExecutorStateUtils.CurrentAttempt attempt =
        ExecutorStateUtils.CurrentAttempt.forApplication(app, List.of(driver));
    assertTrue(attempt.owns(deleted("a-1", ExecutorState.COMPLETED)));
    // A deleted executor of a deleted application with the same name, and of another attempt
    assertFalse(
        attempt.owns(
            deleted("a-12", "sentinel-0", "old-driver", APP_CREATED, ExecutorState.FAILED)));
    assertFalse(
        attempt.owns(
            deleted("a-1", "sentinel-previous", "old-driver", APP_CREATED, ExecutorState.FAILED)));
    // Once the driver is gone, as for the executor pods
    app.setStatus(app.getStatus().withExecutorCounts(1, 1, null));
    attempt = ExecutorStateUtils.CurrentAttempt.forApplication(app, List.of());
    assertTrue(attempt.owns(deleted("a-1", ExecutorState.COMPLETED)));
    assertFalse(
        attempt.owns(
            deleted(
                "a-12", "sentinel-0", "old-driver", "2026-12-01T09:59:59Z", ExecutorState.FAILED)));
  }

  @Test
  void observeKeepsAMissingExecutorAsUnknownWhileTheDriverRuns() {
    setState(
        ApplicationStateSummary.RunningHealthy,
        Map.of(
            "app-exec-1", ExecutorState.RUNNING,
            "app-exec-2", ExecutorState.PENDING,
            "app-exec-3", ExecutorState.FAILED,
            "app-exec-4", ExecutorState.COMPLETED));
    assertEquals(
        Map.of(
            "app-exec-1", ExecutorState.UNKNOWN,
            "app-exec-2", ExecutorState.UNKNOWN,
            "app-exec-3", ExecutorState.FAILED,
            "app-exec-4", ExecutorState.COMPLETED),
        ExecutorStateUtils.observe(app, List.of(), 1000));
  }

  @Test
  void observeCompletesAMissingExecutorAfterTheApplicationSucceeded() {
    setState(ApplicationStateSummary.Succeeded, Map.of("app-exec-1", ExecutorState.RUNNING));
    assertEquals(
        Map.of("app-exec-1", ExecutorState.COMPLETED),
        ExecutorStateUtils.observe(app, List.of(), 1000));

    RestartConfig noRetryConfig = new RestartConfig();
    noRetryConfig.setRestartPolicy(RestartPolicy.Never);
    // The write which terminates the application records it as well
    app.setStatus(app.getStatus().terminateOrRestart(noRetryConfig, "", false));
    assertEquals(
        ApplicationStateSummary.ResourceReleased,
        app.getStatus().getCurrentState().getCurrentStateSummary());
    assertEquals(Map.of("app-exec-1", ExecutorState.COMPLETED), app.getStatus().getExecutorState());
  }

  @Test
  void observeFailsAMissingExecutorOtherwise() {
    setState(ApplicationStateSummary.Failed, Map.of("app-exec-1", ExecutorState.UNKNOWN));
    assertEquals(
        Map.of("app-exec-1", ExecutorState.FAILED),
        ExecutorStateUtils.observe(app, List.of(), 1000));
  }

  @Test
  void observeUpdatesARecordedExecutorWhosePodIsPresent() {
    setState(ApplicationStateSummary.RunningHealthy, Map.of("app-exec-1", ExecutorState.FAILED));
    assertEquals(
        Map.of("app-exec-1", ExecutorState.RUNNING),
        ExecutorStateUtils.observe(
            app, List.of(currentExecutorPod("app-exec-1", "1", "Running")), 1000));
  }

  @Test
  void observeDoesNotChangeTheStatus() {
    setState(ApplicationStateSummary.RunningHealthy, Map.of("app-exec-1", ExecutorState.RUNNING));
    ExecutorStateUtils.observe(
        app, List.of(currentExecutorPod("app-exec-2", "2", "Running")), 1000);
    assertEquals(Map.of("app-exec-1", ExecutorState.RUNNING), app.getStatus().getExecutorState());
  }

  @Test
  void countsThePendingAndRunningExecutorPodsOfTheCurrentAttempt() {
    List<Pod> pods =
        List.of(
            currentExecutorPod("app-exec-1", "1", "Running"),
            currentExecutorPod("app-exec-2", "2", "Pending"),
            currentExecutorPod("app-exec-3", "3", "Succeeded"),
            currentExecutorPod("app-exec-4", "4", "Failed"),
            currentExecutorPod("app-exec-5", "5", "Unknown"),
            currentExecutorPod("app-exec-6", "6", null));
    assertEquals(2, ExecutorStateUtils.countActiveExecutors(pods));
    assertEquals(0, ExecutorStateUtils.countActiveExecutors(List.of()));
  }

  private static Pod withReady(Pod pod, String ready) {
    return new PodBuilder(pod)
        .editStatus()
        .addNewCondition()
        .withType("Ready")
        .withStatus(ready)
        .endCondition()
        .endStatus()
        .build();
  }

  @Test
  void countsTheRunningAndReadyExecutorPodsOfTheCurrentAttempt() {
    Pod deleting = withReady(currentExecutorPod("app-exec-4", "4", "Running"), "True");
    deleting.getMetadata().setDeletionTimestamp("2026-11-06T00:00:00Z");
    List<Pod> pods =
        List.of(
            withReady(currentExecutorPod("app-exec-1", "1", "Running"), "True"),
            withReady(currentExecutorPod("app-exec-2", "2", "Running"), "False"),
            currentExecutorPod("app-exec-3", "3", "Running"),
            deleting,
            currentExecutorPod("app-exec-5", "5", "Pending"),
            withReady(currentExecutorPod("app-exec-6", "6", "Succeeded"), "False"));
    assertEquals(1, ExecutorStateUtils.countReadyExecutors(pods));
    assertEquals(0, ExecutorStateUtils.countReadyExecutors(List.of()));
  }

  @Test
  void findsTheHighestExecutorIdOfTheCurrentAttempt() {
    List<Pod> pods =
        List.of(
            currentExecutorPod("app-exec-3", "3", "Running"),
            currentExecutorPod("app-exec-12", "12", "Succeeded"));
    assertEquals(OptionalLong.of(12), ExecutorStateUtils.highestExecutorId(pods));
    assertEquals(OptionalLong.empty(), ExecutorStateUtils.highestExecutorId(List.of()));
  }

  @Test
  void readsTheExecutorIdFromTheLabelOnly() {
    assertEquals(
        OptionalLong.of(7),
        ExecutorStateUtils.executorId(currentExecutorPod("app-exec-9", "7", "Running")));
    // A missing, placeholder or invalid label is no ID yet, whatever the pod name ends with
    assertEquals(
        OptionalLong.empty(),
        ExecutorStateUtils.executorId(currentExecutorPod("app-exec-9", null, "Running")));
    assertEquals(
        OptionalLong.empty(),
        ExecutorStateUtils.executorId(currentExecutorPod("app-exec-9", "x", "Running")));
    assertEquals(
        OptionalLong.empty(),
        ExecutorStateUtils.executorId(currentExecutorPod("app-exec-9", "0", "Running")));
  }

  @Test
  void ignoresTheExecutorsOfTheDeploymentAllocatorUntilTheyGetAnId() {
    // The Deployment allocator names its pods after their ReplicaSet with a random suffix, and
    // labels them EXECID until their executor gets an ID from the driver
    List<Pod> pods =
        List.of(
            currentExecutorPod("spark-d-pi-0-0-6b7d9f5c48-xz245", "EXECID", "Pending"),
            currentExecutorPod("spark-d-pi-0-0-6b7d9f5c48-q7k2m", "3", "Running"));
    assertEquals(OptionalLong.of(3), ExecutorStateUtils.highestExecutorId(pods));
    assertEquals(OptionalLong.empty(), ExecutorStateUtils.highestExecutorId(pods.subList(0, 1)));
  }

  @Test
  void theExecutorsOfTheCurrentAttemptAreThoseItsDriverOwns() {
    Pod driver = driverPod(DRIVER_UID, "sentinel-0", APP_UID, "2026-12-01T10:00:05Z");
    ExecutorStateUtils.CurrentAttempt attempt =
        ExecutorStateUtils.CurrentAttempt.forApplication(app, List.of(driver));
    assertTrue(attempt.owns(ownedBy(currentExecutorPod("a-1", "1", "Running"), DRIVER_UID, null)));
    // An executor of a deleted application with the same name, whose driver had another UID
    assertFalse(
        attempt.owns(ownedBy(currentExecutorPod("a-1", "12", "Running"), "old-driver", null)));
  }

  @Test
  void recordsNothingForAReCreatedApplicationBeforeItsDriverExists() {
    // The deleted application with the same name had the same app id, and its executors terminate
    Pod oldExecutor =
        ownedBy(currentExecutorPod("a-1", "12", "Running"), "old-driver", "2026-12-01T09:00:00Z");
    Pod oldDriver = driverPod("old-driver", "sentinel-0", "old-app-uid", "2026-12-01T09:00:00Z");
    assertFalse(ExecutorStateUtils.CurrentAttempt.forApplication(app, List.of()).owns(oldExecutor));
    assertFalse(
        ExecutorStateUtils.CurrentAttempt.forApplication(app, List.of(oldDriver))
            .owns(oldExecutor));
  }

  @Test
  void theNewestDriverOfTheAttemptOwnsItsExecutors() {
    // With a configured spark.app.id, a previous attempt's driver which terminates has the same id
    app.getSpec().getSparkConf().put("spark.app.id", "configured");
    Pod previous = driverPod("previous", "configured", APP_UID, "2026-12-01T10:00:05Z");
    Pod current = driverPod("current", "configured", APP_UID, "2026-12-01T10:05:00Z");
    ExecutorStateUtils.CurrentAttempt attempt =
        ExecutorStateUtils.CurrentAttempt.forApplication(app, List.of(previous, current));
    Pod executor = executorPod("a-1", "configured", "1", "Running");
    assertTrue(attempt.owns(ownedBy(executor, "current", null)));
    assertFalse(attempt.owns(ownedBy(executor, "previous", null)));
    // A driver of another attempt or which the application does not own is not the driver
    assertFalse(
        ExecutorStateUtils.CurrentAttempt.forApplication(
                app, List.of(driverPod("other", "sentinel-0", APP_UID, APP_CREATED)))
            .owns(ownedBy(executor, "other", null)));
    assertFalse(
        ExecutorStateUtils.CurrentAttempt.forApplication(
                app, List.of(driverPod("other", "configured", "other-app", APP_CREATED)))
            .owns(ownedBy(executor, "other", null)));
  }

  @Test
  void onceTheDriverIsGoneTheExecutorsOfTheAttemptAreToldApartByIdAndCreationTime() {
    Pod executor =
        ownedBy(currentExecutorPod("a-1", "1", "Running"), DRIVER_UID, "2026-12-01T10:00:10Z");
    // Before the attempt had an executor, none belongs to it without a driver
    assertFalse(ExecutorStateUtils.CurrentAttempt.forApplication(app, List.of()).owns(executor));
    app.setStatus(app.getStatus().withExecutorCounts(1, 1, null));
    ExecutorStateUtils.CurrentAttempt attempt =
        ExecutorStateUtils.CurrentAttempt.forApplication(app, List.of());
    assertTrue(attempt.owns(executor));
    assertTrue(
        attempt.owns(ownedBy(currentExecutorPod("a-2", "2", "Running"), DRIVER_UID, APP_CREATED)));
    // An executor of another attempt, or created before the application
    assertFalse(
        attempt.owns(
            ownedBy(executorPod("a-3", "sentinel-1", "3", "Running"), DRIVER_UID, APP_CREATED)));
    assertFalse(
        attempt.owns(
            ownedBy(
                currentExecutorPod("a-4", "4", "Running"), "old-driver", "2026-12-01T09:59:59Z")));
  }

  @Test
  void warnsOnlyWhenTheExecutorsLeftOutChangeTheExecutorStates() {
    TestLogAppender appender = new TestLogAppender();
    appender.start();
    LoggerContext ctx = (LoggerContext) LogManager.getContext(false);
    ctx.getConfiguration().getRootLogger().addAppender(appender, Level.WARN, null);
    ctx.updateLoggers();
    try {
      List<Pod> pods =
          List.of(
              currentExecutorPod("app-exec-1", "1", "Running"),
              currentExecutorPod("app-exec-2", "2", "Running"),
              currentExecutorPod("app-exec-3", "3", "Running"));
      SortedMap<String, ExecutorState> first = ExecutorStateUtils.observe(app, pods, 2);
      assertEquals(1, appender.messages.size());
      // The next reconciliations leave out the same executor, and record the same states
      setState(ApplicationStateSummary.RunningHealthy, first);
      ExecutorStateUtils.observe(app, pods, 2);
      ExecutorStateUtils.observe(app, pods, 2);
      assertEquals(1, appender.messages.size());
      // Once a recorded executor is gone, the states change, while one is still left out
      ExecutorStateUtils.observe(
          app,
          List.of(
              currentExecutorPod("app-exec-2", "2", "Running"),
              currentExecutorPod("app-exec-3", "3", "Running"),
              currentExecutorPod("app-exec-4", "4", "Running")),
          2);
      assertEquals(2, appender.messages.size());
    } finally {
      ctx.getConfiguration().getRootLogger().removeAppender(appender.getName());
      ctx.updateLoggers();
      appender.stop();
    }
  }

  /** Collects the messages logged by {@link ExecutorStateUtils}. */
  private static final class TestLogAppender extends AbstractAppender {
    private final List<String> messages = new CopyOnWriteArrayList<>();

    private TestLogAppender() {
      super(
          "ExecutorStateUtilsTestLogAppender",
          null,
          PatternLayout.createDefaultLayout(),
          false,
          Property.EMPTY_ARRAY);
    }

    @Override
    public void append(LogEvent event) {
      if (ExecutorStateUtils.class.getName().equals(event.getLoggerName())) {
        messages.add(event.getMessage().getFormattedMessage());
      }
    }
  }

  @Test
  void thePreviousDriverOfTheSameNameIsNotTheDriverOfARestartedAttempt() {
    // With a configured spark.app.id, every attempt's driver pod has the same name and app id.
    // Right after a restart, the pod informer may still hold only the previous driver, being
    // deleted.
    app.getSpec().getSparkConf().put("spark.app.id", "configured");
    RestartConfig restartConfig = new RestartConfig();
    restartConfig.setRestartPolicy(RestartPolicy.Always);
    restartConfig.setMaxRestartAttempts(1L);
    ApplicationStatus restarted =
        app.getStatus()
            .appendNewState(new ApplicationState(ApplicationStateSummary.Failed, ""))
            .terminateOrRestart(restartConfig, "", false);
    restarted.getCurrentState().setLastTransitionTime("2026-12-01T11:00:00.500Z");
    app.setStatus(restarted);
    Pod previous = driverPod("previous", "configured", APP_UID, "2026-12-01T10:00:05Z");
    previous.getMetadata().setDeletionTimestamp("2026-12-01T10:59:00Z");
    Pod executor =
        ownedBy(executorPod("a-12", "configured", "12", "Running"), "previous", APP_CREATED);
    assertFalse(
        ExecutorStateUtils.CurrentAttempt.forApplication(app, List.of(previous)).owns(executor));
    // The driver of the restarted attempt, once it exists, owns its executors
    Pod current = driverPod("current", "configured", APP_UID, "2026-12-01T11:00:00Z");
    assertTrue(
        ExecutorStateUtils.CurrentAttempt.forApplication(app, List.of(previous, current))
            .owns(
                ownedBy(
                    executorPod("a-1", "configured", "1", "Running"),
                    "current",
                    "2026-12-01T11:00:02Z")));
  }

  @Test
  void theAttemptStartsWithItsFirstState() {
    assertEquals(Instant.parse(APP_CREATED), ExecutorStateUtils.attemptStart(app.getStatus()));
    RestartConfig restartConfig = new RestartConfig();
    restartConfig.setRestartPolicy(RestartPolicy.Always);
    restartConfig.setMaxRestartAttempts(1L);
    ApplicationStatus restarted =
        app.getStatus()
            .appendNewState(new ApplicationState(ApplicationStateSummary.Failed, ""))
            .terminateOrRestart(restartConfig, "", false);
    restarted.getCurrentState().setLastTransitionTime("2026-12-01T11:00:00.900Z");
    // Truncated to seconds, like the creation time of a pod which the attempt creates
    assertEquals(
        Instant.parse("2026-12-01T11:00:00Z"), ExecutorStateUtils.attemptStart(restarted));
  }

  @Test
  void missingExecutorOfARetainedSucceededApplicationIsCompleted() {
    setState(ApplicationStateSummary.Succeeded, Map.of("app-exec-1", ExecutorState.RUNNING));
    app.setStatus(
        app.getStatus()
            .appendNewState(
                new ApplicationState(
                    ApplicationStateSummary.TerminatedWithoutReleaseResources, "")));
    assertEquals(
        Map.of("app-exec-1", ExecutorState.COMPLETED),
        ExecutorStateUtils.observe(app, List.of(), 1000));
  }

  private static OwnerReference appsOwner(String kind, String uid) {
    return new OwnerReferenceBuilder()
        .withApiVersion("apps/v1")
        .withKind(kind)
        .withName(kind.toLowerCase(java.util.Locale.ROOT) + "-" + uid)
        .withUid(uid)
        .withController(true)
        .build();
  }

  private static Pod ownedThrough(String name, OwnerReference owner) {
    Pod pod = currentExecutorPodOf(name);
    pod.getMetadata().setOwnerReferences(List.of(owner));
    pod.getMetadata().setCreationTimestamp("2026-12-01T10:00:10Z");
    return pod;
  }

  private static Pod currentExecutorPodOf(String name) {
    return executorPod(name, "sentinel-0", null, "Running");
  }

  @Test
  void theExecutorsOfTheStatefulSetAndDeploymentAllocatorsAreThoseOfTheDriver() {
    // The driver pod owns a StatefulSet, or a Deployment, which owns the executor pods directly, or
    // through a ReplicaSet
    Pod driver = driverPod(DRIVER_UID, "sentinel-0", APP_UID, "2026-12-01T10:00:05Z");
    Map<String, List<OwnerReference>> owners =
        Map.of(
            "sts-uid", List.of(ownerReference(DRIVER_UID)),
            "rs-uid", List.of(appsOwner("Deployment", "deploy-uid")),
            "deploy-uid", List.of(ownerReference(DRIVER_UID)),
            "other-rs-uid", List.of(appsOwner("Deployment", "other-deploy-uid")),
            "other-deploy-uid", List.of(ownerReference("old-driver")));
    ExecutorStateUtils.CurrentAttempt attempt =
        ExecutorStateUtils.CurrentAttempt.forApplication(
            app, List.of(driver), reference -> owners.getOrDefault(reference.getUid(), List.of()));
    assertTrue(attempt.owns(ownedThrough("a-1", appsOwner("StatefulSet", "sts-uid"))));
    assertTrue(attempt.owns(ownedThrough("a-2", appsOwner("ReplicaSet", "rs-uid"))));
    // The ReplicaSet of another driver's Deployment, and an object whose owners are not known
    assertFalse(attempt.owns(ownedThrough("a-3", appsOwner("ReplicaSet", "other-rs-uid"))));
    assertFalse(attempt.owns(ownedThrough("a-4", appsOwner("StatefulSet", "unknown-uid"))));
    // Without a lookup of the owners, only the executor pods of the driver pod belong to it
    assertFalse(
        ExecutorStateUtils.CurrentAttempt.forApplication(app, List.of(driver))
            .owns(ownedThrough("a-1", appsOwner("StatefulSet", "sts-uid"))));
  }
}
