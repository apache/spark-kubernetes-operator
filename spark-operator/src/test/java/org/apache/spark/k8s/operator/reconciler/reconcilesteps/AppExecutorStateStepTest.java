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

package org.apache.spark.k8s.operator.reconciler.reconcilesteps;

import static org.apache.spark.k8s.operator.utils.TestUtils.setConfigKey;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.apache.spark.k8s.operator.Constants;
import org.apache.spark.k8s.operator.SparkApplication;
import org.apache.spark.k8s.operator.config.SparkOperatorConf;
import org.apache.spark.k8s.operator.context.SparkAppContext;
import org.apache.spark.k8s.operator.reconciler.ReconcileProgress;
import org.apache.spark.k8s.operator.status.ApplicationState;
import org.apache.spark.k8s.operator.status.ApplicationStateSummary;
import org.apache.spark.k8s.operator.status.ApplicationStatus;
import org.apache.spark.k8s.operator.status.ExecutorState;
import org.apache.spark.k8s.operator.utils.DeletedExecutorPods;
import org.apache.spark.k8s.operator.utils.SparkAppStatusRecorder;
import org.apache.spark.k8s.operator.utils.TestUtils;

class AppExecutorStateStepTest {
  private static final String DRIVER_UID = "driver-uid";
  private static final String ATTEMPT_STARTED = "2026-12-01T10:00:00Z";
  private static final String POD_CREATED = "2026-12-01T10:00:10Z";

  private SparkAppContext mockContext;
  private SparkAppStatusRecorder mockRecorder;
  private SparkApplication app;
  private DeletedExecutorPods deletedExecutorPods;
  private AppExecutorStateStep step;

  @BeforeEach
  void setUp() {
    // The executor states are off by default; most tests here check them
    setConfigKey(SparkOperatorConf.EXECUTOR_STATE_ENABLED, true);
    mockContext = mock(SparkAppContext.class);
    mockRecorder = mock(SparkAppStatusRecorder.class);
    app = TestUtils.createMockApp("default");
    app.getMetadata().setUid("app-uid");
    app.getSpec().getSparkConf().put("spark.dynamicAllocation.enabled", "true");
    ApplicationStatus submitted = new ApplicationStatus();
    // The attempt starts when the application is submitted, before its pods are created
    submitted.getCurrentState().setLastTransitionTime(ATTEMPT_STARTED);
    app.setStatus(
        submitted.appendNewState(new ApplicationState(ApplicationStateSummary.RunningHealthy, "")));
    deletedExecutorPods = new DeletedExecutorPods();
    step = new AppExecutorStateStep(deletedExecutorPods);
    when(mockContext.getResource()).thenReturn(app);
    when(mockContext.getDriverPodsForApplication()).thenReturn(Set.of(driverPod(DRIVER_UID)));
    when(mockRecorder.persistStatusUnlessConflict(
            any(SparkAppContext.class), any(ApplicationStatus.class)))
        .thenAnswer(
            invocation -> {
              app.setStatus(invocation.getArgument(1));
              return true;
            });
  }

  @AfterEach
  void tearDown() {
    setConfigKey(SparkOperatorConf.EXECUTOR_STATE_ENABLED, false);
  }

  /** Records a deleted pod of the application, which exists. */
  private void recordDeleted(Pod pod) {
    deletedExecutorPods.record(pod, id -> Optional.of(app));
  }

  private static Pod driverPod(String uid) {
    return new PodBuilder()
        .withNewMetadata()
        .withName("sentinel-0-driver")
        .withNamespace("default")
        .withUid(uid)
        .withCreationTimestamp(POD_CREATED)
        .addToLabels(Constants.LABEL_SPARK_APPLICATION_NAME, "sentinel")
        .addToLabels(Constants.LABEL_SPARK_ROLE_NAME, Constants.LABEL_SPARK_ROLE_DRIVER_VALUE)
        .addToLabels(Constants.LABEL_SPARK_APP_ID, "sentinel-0")
        .addToOwnerReferences(new OwnerReferenceBuilder().withUid("app-uid").build())
        .endMetadata()
        .build();
  }

  private static Pod executorPod(String name, String phase) {
    return executorPodOwnedBy(name, phase, DRIVER_UID);
  }

  private static Pod executorPodOwnedBy(String name, String phase, String driverUid) {
    return new PodBuilder()
        .withNewMetadata()
        .withName(name)
        .withNamespace("default")
        .withCreationTimestamp(POD_CREATED)
        .addToLabels(Constants.LABEL_SPARK_APPLICATION_NAME, "sentinel")
        .addToLabels(Constants.LABEL_SPARK_ROLE_NAME, Constants.LABEL_SPARK_ROLE_EXECUTOR_VALUE)
        .addToLabels(Constants.LABEL_SPARK_APP_ID, "sentinel-0")
        .addToOwnerReferences(new OwnerReferenceBuilder().withUid(driverUid).build())
        .endMetadata()
        .withNewStatus()
        .withPhase(phase)
        .endStatus()
        .build();
  }

  @Test
  void recordsNothingForAReCreatedApplicationBeforeItsDriverExists() {
    // The executors of a deleted application with the same name are still terminating
    when(mockContext.getDriverPodsForApplication()).thenReturn(Set.of());
    when(mockContext.getExecutorsForApplication())
        .thenReturn(Set.of(executorPodOwnedBy("app-exec-12", "Running", "old-driver")));

    assertEquals(ReconcileProgress.proceed(), step.reconcile(mockContext, mockRecorder));

    verify(mockRecorder, never())
        .persistStatusUnlessConflict(any(SparkAppContext.class), any(ApplicationStatus.class));
    assertNull(app.getStatus().getActiveExecutors());
    assertNull(app.getStatus().getMaxExecutorId());
  }

  @Test
  void countsOnlyTheExecutorsWhichTheDriverOfTheAttemptOwns() {
    Pod oldExecutor = executorPodOwnedBy("app-exec-12", "Running", "old-driver");
    oldExecutor.getMetadata().getLabels().put(Constants.LABEL_SPARK_EXECUTOR_ID, "12");
    Pod executor = executorPod("app-exec-1", "Running");
    executor.getMetadata().getLabels().put(Constants.LABEL_SPARK_EXECUTOR_ID, "1");
    when(mockContext.getExecutorsForApplication()).thenReturn(Set.of(executor, oldExecutor));

    assertEquals(ReconcileProgress.proceed(), step.reconcile(mockContext, mockRecorder));

    assertEquals(Map.of("app-exec-1", ExecutorState.RUNNING), app.getStatus().getExecutorState());
    assertEquals(1, app.getStatus().getActiveExecutors());
    assertEquals(1L, app.getStatus().getMaxExecutorId());
  }

  @Test
  void forgetsTheDeletedExecutorsOfAnotherIncarnationWithoutRecordingThem() {
    // A deleted application with the same name had the same app id, and another driver
    recordDeleted(executorPodOwnedBy("app-exec-12", "Failed", "old-driver"));
    when(mockContext.getExecutorsForApplication())
        .thenReturn(Set.of(executorPod("app-exec-1", "Running")));

    assertEquals(ReconcileProgress.proceed(), step.reconcile(mockContext, mockRecorder));

    assertEquals(Map.of("app-exec-1", ExecutorState.RUNNING), app.getStatus().getExecutorState());
    assertTrue(deletedExecutorPods.get(ResourceID.fromResource(app)).isEmpty());
  }

  @Test
  void doesNotWriteATerminatedApplication() {
    app.setStatus(
        app.getStatus()
            .withExecutorState(Map.of("app-exec-1", ExecutorState.FAILED))
            .withExecutorCounts(0, 0, 1L)
            .appendNewState(new ApplicationState(ApplicationStateSummary.Succeeded, ""))
            .appendNewState(new ApplicationState(ApplicationStateSummary.ResourceReleased, "")));
    ApplicationStatus terminated = app.getStatus();
    // e.g. an executor pod which is still being deleted, or a stale record
    when(mockContext.getExecutorsForApplication())
        .thenReturn(Set.of(executorPod("app-exec-1", "Running")));
    recordDeleted(executorPod("app-exec-1", "Succeeded"));

    assertEquals(ReconcileProgress.proceed(), step.reconcile(mockContext, mockRecorder));

    verify(mockRecorder, never())
        .persistStatusUnlessConflict(any(SparkAppContext.class), any(ApplicationStatus.class));
    assertEquals(terminated, app.getStatus());
    assertTrue(deletedExecutorPods.get(ResourceID.fromResource(app)).isEmpty());
  }

  @Test
  void recordsZeroCountsForAnAttemptWhoseOnlyExecutorFailedBeforeItWasSeen() {
    when(mockContext.getExecutorsForApplication())
        .thenReturn(Set.of(executorPod("app-exec-1", "1", "Failed")));

    assertEquals(ReconcileProgress.proceed(), step.reconcile(mockContext, mockRecorder));

    assertEquals(0, app.getStatus().getActiveExecutors());
    assertEquals(0, app.getStatus().getReadyExecutors());
    assertEquals(1L, app.getStatus().getMaxExecutorId());
    assertEquals(Map.of("app-exec-1", ExecutorState.FAILED), app.getStatus().getExecutorState());
  }

  @Test
  void keepsRecordingAnApplicationWhichRetainsItsResources() {
    // e.g. after ExecutorsStartTimedOut with resourceRetainPolicy OnFailure, the driver and its
    // executors keep running
    app.setStatus(
        app.getStatus()
            .withExecutorCounts(1, 1, 1L)
            .appendNewState(
                new ApplicationState(ApplicationStateSummary.ExecutorsStartTimedOut, ""))
            .appendNewState(
                new ApplicationState(
                    ApplicationStateSummary.TerminatedWithoutReleaseResources, "")));
    assertEquals(1, app.getStatus().getActiveExecutors());
    when(mockContext.getExecutorsForApplication())
        .thenReturn(
            Set.of(readyExecutorPod("app-exec-1", "1"), executorPod("app-exec-2", "2", "Pending")));

    assertEquals(ReconcileProgress.proceed(), step.reconcile(mockContext, mockRecorder));

    assertEquals(2, app.getStatus().getActiveExecutors());
    assertEquals(1, app.getStatus().getReadyExecutors());
    assertEquals(2L, app.getStatus().getMaxExecutorId());
  }

  @Test
  void recordsAChangedExecutorState() {
    when(mockContext.getExecutorsForApplication())
        .thenReturn(Set.of(executorPod("app-exec-1", "Running")));

    assertEquals(ReconcileProgress.proceed(), step.reconcile(mockContext, mockRecorder));

    assertEquals(Map.of("app-exec-1", ExecutorState.RUNNING), app.getStatus().getExecutorState());
    assertEquals(
        ApplicationStateSummary.RunningHealthy,
        app.getStatus().getCurrentState().getCurrentStateSummary());
  }

  @Test
  void skipsTheStatusUpdateWhenNothingChanged() {
    app.setStatus(
        app.getStatus()
            .withExecutorState(Map.of("app-exec-1", ExecutorState.RUNNING))
            .withExecutorCounts(1, 0, 1L));
    when(mockContext.getExecutorsForApplication())
        .thenReturn(Set.of(executorPod("app-exec-1", "Running")));

    assertEquals(ReconcileProgress.proceed(), step.reconcile(mockContext, mockRecorder));

    verify(mockRecorder, never())
        .persistStatusUnlessConflict(any(SparkAppContext.class), any(ApplicationStatus.class));
  }

  @Test
  void countsTheExecutorsOfASuspendedApplicationDownAsTheyAreDeleted() {
    // The driver pod is deleted when the application is suspended, and its executor pods after it
    app.setStatus(
        app.getStatus()
            .withExecutorState(
                Map.of("app-exec-1", ExecutorState.RUNNING, "app-exec-2", ExecutorState.RUNNING))
            .withExecutorCounts(2, 2, 2L)
            .appendNewState(new ApplicationState(ApplicationStateSummary.Suspended, "")));
    when(mockContext.getDriverPodsForApplication()).thenReturn(Set.of());
    Pod terminating = executorPod("app-exec-1", "2", "Running");
    terminating.getMetadata().setDeletionTimestamp("2026-12-01T10:00:00Z");
    when(mockContext.getExecutorsForApplication()).thenReturn(Set.of(terminating));
    recordDeleted(executorPod("app-exec-2", "Failed"));

    assertEquals(ReconcileProgress.proceed(), step.reconcile(mockContext, mockRecorder));

    assertEquals(1, app.getStatus().getActiveExecutors());
    assertEquals(0, app.getStatus().getReadyExecutors());
    assertEquals(2L, app.getStatus().getMaxExecutorId());
    assertEquals(
        Map.of("app-exec-1", ExecutorState.RUNNING, "app-exec-2", ExecutorState.FAILED),
        app.getStatus().getExecutorState());
    assertTrue(deletedExecutorPods.get(ResourceID.fromResource(app)).isEmpty());

    // Once every executor pod is gone
    when(mockContext.getExecutorsForApplication()).thenReturn(Set.of());
    recordDeleted(executorPod("app-exec-1", "Succeeded"));

    assertEquals(ReconcileProgress.proceed(), step.reconcile(mockContext, mockRecorder));

    assertEquals(0, app.getStatus().getActiveExecutors());
    assertEquals(0, app.getStatus().getReadyExecutors());
    assertEquals(2L, app.getStatus().getMaxExecutorId());
    assertEquals(
        Map.of("app-exec-1", ExecutorState.COMPLETED, "app-exec-2", ExecutorState.FAILED),
        app.getStatus().getExecutorState());
  }

  @Test
  void proceedsFromTheWrittenStatusWhenTheStatusUpdateFails() {
    // Like StatusRecorder, which sets the status on the resource before it writes it
    when(mockRecorder.persistStatusUnlessConflict(
            any(SparkAppContext.class), any(ApplicationStatus.class)))
        .thenAnswer(
            invocation -> {
              app.setStatus(invocation.getArgument(1));
              return false;
            });
    ApplicationStatus written = app.getStatus();
    when(mockContext.getExecutorsForApplication())
        .thenReturn(Set.of(executorPod("app-exec-1", "Pending")));

    // The following steps, e.g. the driver observers, run rather than wait for the write
    assertEquals(ReconcileProgress.proceed(), step.reconcile(mockContext, mockRecorder));

    assertEquals(written, app.getStatus());
  }

  @Test
  void recordsAndForgetsTheFinalStateOfADeletedExecutor() {
    app.setStatus(app.getStatus().withExecutorState(Map.of("app-exec-1", ExecutorState.RUNNING)));
    recordDeleted(executorPod("app-exec-1", "Succeeded"));
    when(mockContext.getExecutorsForApplication()).thenReturn(Set.of());

    assertEquals(ReconcileProgress.proceed(), step.reconcile(mockContext, mockRecorder));

    assertEquals(
        Map.of("app-exec-1", ExecutorState.COMPLETED), app.getStatus().getExecutorState());
    assertTrue(deletedExecutorPods.get(ResourceID.fromResource(app)).isEmpty());
  }

  @Test
  void keepsADeletedExecutorWhenTheStatusUpdateFails() {
    when(mockRecorder.persistStatusUnlessConflict(
            any(SparkAppContext.class), any(ApplicationStatus.class)))
        .thenReturn(false);
    recordDeleted(executorPod("app-exec-1", "Failed"));
    when(mockContext.getExecutorsForApplication()).thenReturn(Set.of());

    assertEquals(ReconcileProgress.proceed(), step.reconcile(mockContext, mockRecorder));

    assertEquals(1, deletedExecutorPods.get(ResourceID.fromResource(app)).size());
  }

  private static Pod executorPod(String name, String executorId, String phase) {
    Pod pod = executorPod(name, phase);
    pod.getMetadata().getLabels().put(Constants.LABEL_SPARK_EXECUTOR_ID, executorId);
    return pod;
  }

  @Test
  void recordsTheActiveExecutorsAndTheHighestExecutorId() {
    when(mockContext.getExecutorsForApplication())
        .thenReturn(
            Set.of(
                executorPod("app-exec-1", "1", "Running"),
                executorPod("app-exec-2", "2", "Pending"),
                executorPod("app-exec-3", "3", "Succeeded")));

    assertEquals(ReconcileProgress.proceed(), step.reconcile(mockContext, mockRecorder));

    assertEquals(2, app.getStatus().getActiveExecutors());
    assertEquals(3L, app.getStatus().getMaxExecutorId());
  }

  private static Pod readyExecutorPod(String name, String executorId) {
    return new PodBuilder(executorPod(name, executorId, "Running"))
        .editStatus()
        .addNewCondition()
        .withType("Ready")
        .withStatus("True")
        .endCondition()
        .endStatus()
        .build();
  }

  @Test
  void recordsTheReadyExecutors() {
    Pod deleting = readyExecutorPod("app-exec-3", "3");
    deleting.getMetadata().setDeletionTimestamp("2026-11-06T00:00:00Z");
    when(mockContext.getExecutorsForApplication())
        .thenReturn(
            Set.of(
                readyExecutorPod("app-exec-1", "1"),
                executorPod("app-exec-2", "2", "Running"),
                deleting,
                executorPod("app-exec-4", "4", "Pending"),
                executorPod("app-exec-5", "5", "Succeeded")));

    step.reconcile(mockContext, mockRecorder);

    assertEquals(4, app.getStatus().getActiveExecutors());
    assertEquals(1, app.getStatus().getReadyExecutors());
  }

  @Test
  void writesTheStatusWhenOnlyTheReadyExecutorsChanged() {
    when(mockContext.getExecutorsForApplication())
        .thenReturn(Set.of(executorPod("app-exec-1", "1", "Running")));
    step.reconcile(mockContext, mockRecorder);
    assertEquals(0, app.getStatus().getReadyExecutors());

    when(mockContext.getExecutorsForApplication())
        .thenReturn(Set.of(readyExecutorPod("app-exec-1", "1")));
    step.reconcile(mockContext, mockRecorder);

    assertEquals(1, app.getStatus().getReadyExecutors());
    verify(mockRecorder, times(2))
        .persistStatusUnlessConflict(any(SparkAppContext.class), any(ApplicationStatus.class));
  }

  @Test
  void keepsTheHighestExecutorIdWhenItsExecutorIsGone() {
    when(mockContext.getExecutorsForApplication())
        .thenReturn(
            Set.of(
                executorPod("app-exec-1", "1", "Running"),
                executorPod("app-exec-5", "5", "Running")));
    step.reconcile(mockContext, mockRecorder);
    assertEquals(2, app.getStatus().getActiveExecutors());
    assertEquals(5L, app.getStatus().getMaxExecutorId());

    // Dynamic Allocation removed the newest executor, and later all of them
    when(mockContext.getExecutorsForApplication())
        .thenReturn(Set.of(executorPod("app-exec-1", "1", "Running")));
    step.reconcile(mockContext, mockRecorder);
    assertEquals(1, app.getStatus().getActiveExecutors());
    assertEquals(5L, app.getStatus().getMaxExecutorId());

    when(mockContext.getExecutorsForApplication()).thenReturn(Set.of());
    step.reconcile(mockContext, mockRecorder);
    assertEquals(0, app.getStatus().getActiveExecutors());
    assertEquals(5L, app.getStatus().getMaxExecutorId());
  }

  @Test
  void leavesAnApplicationWithoutExecutorsUnwritten() {
    when(mockContext.getExecutorsForApplication()).thenReturn(Set.of());

    assertEquals(ReconcileProgress.proceed(), step.reconcile(mockContext, mockRecorder));

    verify(mockRecorder, never())
        .persistStatusUnlessConflict(any(SparkAppContext.class), any(ApplicationStatus.class));
    assertNull(app.getStatus().getActiveExecutors());
    assertNull(app.getStatus().getReadyExecutors());
    assertNull(app.getStatus().getMaxExecutorId());
  }

  @Test
  void writesTheStatusWhenOnlyTheActiveExecutorsChanged() {
    app.setStatus(
        app.getStatus()
            .withExecutorState(Map.of("app-exec-1", ExecutorState.RUNNING))
            .withExecutorCounts(2, 0, 1L));
    when(mockContext.getExecutorsForApplication())
        .thenReturn(Set.of(executorPod("app-exec-1", "1", "Running")));

    step.reconcile(mockContext, mockRecorder);

    assertEquals(1, app.getStatus().getActiveExecutors());
    verify(mockRecorder)
        .persistStatusUnlessConflict(any(SparkAppContext.class), any(ApplicationStatus.class));
  }

  @Test
  void countsEveryActiveAndReadyExecutorBeyondTheExecutorStateLimit() {
    setConfigKey(SparkOperatorConf.MAX_TRACKED_EXECUTOR_PER_APP, 2);
    try {
      when(mockContext.getExecutorsForApplication())
          .thenReturn(
              Set.of(
                  readyExecutorPod("app-exec-1", "1"),
                  readyExecutorPod("app-exec-2", "2"),
                  readyExecutorPod("app-exec-3", "3"),
                  executorPod("app-exec-4", "4", "Pending")));

      step.reconcile(mockContext, mockRecorder);

      assertEquals(2, app.getStatus().getExecutorState().size());
      assertEquals(4, app.getStatus().getActiveExecutors());
      assertEquals(3, app.getStatus().getReadyExecutors());
      assertEquals(4L, app.getStatus().getMaxExecutorId());
    } finally {
      setConfigKey(SparkOperatorConf.MAX_TRACKED_EXECUTOR_PER_APP, 1000);
    }
  }

  @Test
  void recordsOnlyTheCountAndTheIdWithoutExecutorStates() {
    setConfigKey(SparkOperatorConf.EXECUTOR_STATE_ENABLED, false);
    when(mockContext.getExecutorsForApplication())
        .thenReturn(Set.of(executorPod("app-exec-1", "1", "Pending")));
    step.reconcile(mockContext, mockRecorder);
    assertTrue(app.getStatus().getExecutorState().isEmpty());
    assertEquals(1, app.getStatus().getActiveExecutors());
    assertEquals(1L, app.getStatus().getMaxExecutorId());
    verify(mockRecorder)
        .persistStatusUnlessConflict(any(SparkAppContext.class), any(ApplicationStatus.class));
    clearInvocations(mockRecorder);

    // The executor starts running: nothing the status records changed, so it is not written
    when(mockContext.getExecutorsForApplication())
        .thenReturn(Set.of(executorPod("app-exec-1", "1", "Running")));
    step.reconcile(mockContext, mockRecorder);
    verify(mockRecorder, never())
        .persistStatusUnlessConflict(any(SparkAppContext.class), any(ApplicationStatus.class));
  }

  @Test
  void clearsTheExecutorStatesOnceTheyAreDisabled() {
    app.setStatus(
        app.getStatus()
            .withExecutorState(Map.of("app-exec-1", ExecutorState.RUNNING))
            .withExecutorCounts(1, 0, 1L));
    when(mockContext.getExecutorsForApplication())
        .thenReturn(Set.of(executorPod("app-exec-1", "1", "Running")));
    setConfigKey(SparkOperatorConf.EXECUTOR_STATE_ENABLED, false);
    step.reconcile(mockContext, mockRecorder);
    assertTrue(app.getStatus().getExecutorState().isEmpty());
    assertEquals(1, app.getStatus().getActiveExecutors());
  }

  @Test
  void recordsNoExecutorCountsWhenTheyAreDisabled() {
    setConfigKey(SparkOperatorConf.EXECUTOR_COUNTS_ENABLED, false);
    try {
      when(mockContext.getExecutorsForApplication())
          .thenReturn(
              Set.of(
                  readyExecutorPod("app-exec-1", "1"), executorPod("app-exec-2", "2", "Pending")));

      step.reconcile(mockContext, mockRecorder);

      assertNull(app.getStatus().getActiveExecutors());
      assertNull(app.getStatus().getReadyExecutors());
      assertNull(app.getStatus().getMaxExecutorId());
      // The executor states have their own switch
      assertEquals(2, app.getStatus().getExecutorState().size());
    } finally {
      setConfigKey(SparkOperatorConf.EXECUTOR_COUNTS_ENABLED, true);
    }
  }

  @Test
  void clearsTheExecutorCountsOnceTheyAreDisabled() {
    app.setStatus(
        app.getStatus()
            .withExecutorState(Map.of("app-exec-1", ExecutorState.RUNNING))
            .withExecutorCounts(1, 1, 1L));
    setConfigKey(SparkOperatorConf.EXECUTOR_COUNTS_ENABLED, false);
    try {
      when(mockContext.getExecutorsForApplication())
          .thenReturn(Set.of(readyExecutorPod("app-exec-1", "1")));

      step.reconcile(mockContext, mockRecorder);

      verify(mockRecorder)
        .persistStatusUnlessConflict(any(SparkAppContext.class), any(ApplicationStatus.class));
      assertNull(app.getStatus().getActiveExecutors());
      assertNull(app.getStatus().getReadyExecutors());
      assertNull(app.getStatus().getMaxExecutorId());

      // Once cleared, nothing is written again while the executors are unchanged
      clearInvocations(mockRecorder);
      step.reconcile(mockContext, mockRecorder);
      verify(mockRecorder, never())
          .persistStatusUnlessConflict(any(SparkAppContext.class), any(ApplicationStatus.class));
    } finally {
      setConfigKey(SparkOperatorConf.EXECUTOR_COUNTS_ENABLED, true);
    }
  }

  @Test
  void writesNothingWithoutDynamicAllocationWhenTheCountsAreDisabled() {
    app.getSpec().getSparkConf().put("spark.dynamicAllocation.enabled", "false");
    setConfigKey(SparkOperatorConf.EXECUTOR_COUNTS_ENABLED, false);
    try {
      when(mockContext.getExecutorsForApplication())
          .thenReturn(Set.of(readyExecutorPod("app-exec-1", "1")));

      step.reconcile(mockContext, mockRecorder);

      verify(mockRecorder, never())
          .persistStatusUnlessConflict(any(SparkAppContext.class), any(ApplicationStatus.class));
      assertNull(app.getStatus().getActiveExecutors());
    } finally {
      setConfigKey(SparkOperatorConf.EXECUTOR_COUNTS_ENABLED, true);
    }
  }

  @Test
  void recordsOnlyTheExecutorCountsWithoutDynamicAllocation() {
    app.getSpec().getSparkConf().put("spark.dynamicAllocation.enabled", "false");
    when(mockContext.getExecutorsForApplication())
        .thenReturn(
            Set.of(readyExecutorPod("app-exec-1", "1"), executorPod("app-exec-3", "3", "Pending")));
    Pod deleted = executorPod("app-exec-2", "2", "Succeeded");
    deleted.getMetadata().getLabels().put(Constants.LABEL_SPARK_APPLICATION_NAME, "sentinel");
    recordDeleted(deleted);

    assertEquals(ReconcileProgress.proceed(), step.reconcile(mockContext, mockRecorder));

    assertEquals(2, app.getStatus().getActiveExecutors());
    assertEquals(1, app.getStatus().getReadyExecutors());
    assertTrue(app.getStatus().getExecutorState().isEmpty());
    assertNull(app.getStatus().getMaxExecutorId());
    // The deleted executors of the application are not kept in memory
    assertTrue(deletedExecutorPods.get(ResourceID.fromResource(app)).isEmpty());

    // An unchanged count is not written again
    clearInvocations(mockRecorder);
    step.reconcile(mockContext, mockRecorder);
    verify(mockRecorder, never())
        .persistStatusUnlessConflict(any(SparkAppContext.class), any(ApplicationStatus.class));
  }

  @Test
  void leavesAnApplicationWithoutDynamicAllocationAndExecutorsUnwritten() {
    app.getSpec().getSparkConf().put("spark.dynamicAllocation.enabled", "false");
    when(mockContext.getExecutorsForApplication()).thenReturn(Set.of());

    step.reconcile(mockContext, mockRecorder);

    verify(mockRecorder, never())
        .persistStatusUnlessConflict(any(SparkAppContext.class), any(ApplicationStatus.class));
    assertNull(app.getStatus().getActiveExecutors());
    assertNull(app.getStatus().getReadyExecutors());
  }
}
