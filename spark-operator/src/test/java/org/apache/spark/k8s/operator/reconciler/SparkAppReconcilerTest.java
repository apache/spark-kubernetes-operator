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

package org.apache.spark.k8s.operator.reconciler;

import static java.net.HttpURLConnection.HTTP_CONFLICT;
import static org.apache.spark.k8s.operator.Constants.LABEL_SPARK_APPLICATION_NAME;
import static org.apache.spark.k8s.operator.config.SparkOperatorConf.API_SECONDARY_RESOURCE_CREATE_BACKOFF_JITTER_MILLIS;
import static org.apache.spark.k8s.operator.config.SparkOperatorConf.API_SECONDARY_RESOURCE_CREATE_BACKOFF_MULTIPLIER;
import static org.apache.spark.k8s.operator.config.SparkOperatorConf.API_SECONDARY_RESOURCE_CREATE_INITIAL_BACKOFF_MILLIS;
import static org.apache.spark.k8s.operator.config.SparkOperatorConf.API_SECONDARY_RESOURCE_CREATE_MAX_ATTEMPTS;
import static org.apache.spark.k8s.operator.config.SparkOperatorConf.API_SECONDARY_RESOURCE_CREATE_MAX_BACKOFF_MILLIS;
import static org.apache.spark.k8s.operator.utils.TestUtils.setConfigKey;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import io.fabric8.kubernetes.api.model.ConditionBuilder;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.dsl.NamespaceableResource;
import io.javaoperatorsdk.operator.api.config.informer.InformerConfiguration;
import io.javaoperatorsdk.operator.api.config.informer.InformerEventSourceConfiguration;
import io.javaoperatorsdk.operator.api.event.EventRecord;
import io.javaoperatorsdk.operator.api.event.EventType;
import io.javaoperatorsdk.operator.api.event.ResourceEventRecorder;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.DeleteControl;
import io.javaoperatorsdk.operator.api.reconciler.EventSourceContext;
import io.javaoperatorsdk.operator.api.reconciler.RetryInfo;
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import io.javaoperatorsdk.operator.processing.event.source.informer.InformerEventSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import org.apache.spark.k8s.operator.SparkAppSubmissionWorker;
import org.apache.spark.k8s.operator.SparkApplication;
import org.apache.spark.k8s.operator.SparkCluster;
import org.apache.spark.k8s.operator.config.SparkOperatorConf;
import org.apache.spark.k8s.operator.context.SparkAppContext;
import org.apache.spark.k8s.operator.kueue.KueueWorkloadUtils;
import org.apache.spark.k8s.operator.kueue.v1beta2.Workload;
import org.apache.spark.k8s.operator.kueue.v1beta2.WorkloadStatus;
import org.apache.spark.k8s.operator.metrics.healthcheck.SentinelManager;
import org.apache.spark.k8s.operator.reconciler.reconcilesteps.AppCleanUpStep;
import org.apache.spark.k8s.operator.reconciler.reconcilesteps.AppReconcileStep;
import org.apache.spark.k8s.operator.reconciler.reconcilesteps.AppSuspendStep;
import org.apache.spark.k8s.operator.reconciler.reconcilesteps.AppValidateStep;
import org.apache.spark.k8s.operator.spec.ApplicationSpec;
import org.apache.spark.k8s.operator.spec.ApplicationTolerations;
import org.apache.spark.k8s.operator.spec.DeploymentMode;
import org.apache.spark.k8s.operator.spec.RestartConfig;
import org.apache.spark.k8s.operator.spec.RestartPolicy;
import org.apache.spark.k8s.operator.status.ApplicationState;
import org.apache.spark.k8s.operator.status.ApplicationStateSummary;
import org.apache.spark.k8s.operator.status.ApplicationStatus;
import org.apache.spark.k8s.operator.utils.EventUtils;
import org.apache.spark.k8s.operator.utils.ModelUtils;
import org.apache.spark.k8s.operator.utils.ReconcilerUtils;
import org.apache.spark.k8s.operator.utils.SecondaryResourceBackoffException;
import org.apache.spark.k8s.operator.utils.SparkAppStatusRecorder;
import org.apache.spark.k8s.operator.utils.Utils;

class SparkAppReconcilerTest {
  private static final Set<ApplicationStateSummary> DRIVER_REQUESTED_STATES =
      EnumSet.range(
          ApplicationStateSummary.DriverRequested,
          ApplicationStateSummary.RunningWithBelowThresholdExecutors);

  private final SparkAppStatusRecorder mockRecorder = mock(SparkAppStatusRecorder.class);
  private final SentinelManager<SparkApplication> mockSentinelManager = mock(SentinelManager.class);
  private final KubernetesClient mockClient = mock(KubernetesClient.class);
  private final Context<SparkApplication> mockContext = mock(Context.class);
  private final ResourceEventRecorder mockEventRecorder = mock(ResourceEventRecorder.class);
  private final Pod mockDriver = mock(Pod.class);
  private final SparkAppSubmissionWorker mockWorker = mock(SparkAppSubmissionWorker.class);
  SparkApplication app = new SparkApplication();
  SparkAppReconciler reconciler =
      new SparkAppReconciler(mockWorker, mockRecorder, mockSentinelManager);

  @BeforeEach
  void beforeEach() {
    when(mockContext.getClient()).thenReturn(mockClient);
    doNothing().when(mockRecorder).removeCachedStatus(any(SparkApplication.class));
    doAnswer(
            invocation -> {
              app.setStatus(invocation.getArgument(1));
              return null;
            })
        .when(mockRecorder)
        .persistStatus(any(SparkAppContext.class), any(ApplicationStatus.class));
    doAnswer(
            invocation -> {
              ApplicationStatus updatedStatus =
                  app.getStatus().appendNewState(invocation.getArgument(1));
              app.setStatus(updatedStatus);
              return null;
            })
        .when(mockRecorder)
        .appendNewStateAndPersist(any(SparkAppContext.class), any(ApplicationState.class));
  }

  @SuppressWarnings("PMD.UnusedLocalVariable")
  @Test
  void testCleanupRunningApp() {
    try (MockedConstruction<SparkAppContext> mockAppContext =
            mockConstruction(
                SparkAppContext.class,
                (mock, context) -> {
                  when(mock.getResource()).thenReturn(app);
                  when(mock.getClient()).thenReturn(mockClient);
                  when(mock.getDriverPod()).thenReturn(Optional.of(mockDriver));
                  when(mock.getDriverPodSpec()).thenReturn(mockDriver);
                  when(mock.getDriverPreResourcesSpec()).thenReturn(List.of());
                  when(mock.getDriverResourcesSpec()).thenReturn(List.of());
                });
        MockedStatic<ReconcilerUtils> utils = Mockito.mockStatic(ReconcilerUtils.class);
        MockedStatic<KueueWorkloadUtils> kueue = Mockito.mockStatic(KueueWorkloadUtils.class)) {
      // delete running app
      app.setStatus(
          app.getStatus()
              .appendNewState(new ApplicationState(ApplicationStateSummary.RunningHealthy, "")));
      DeleteControl deleteControl = reconciler.cleanup(app, mockContext);
      assertFalse(deleteControl.isRemoveFinalizer());
      utils.verify(() -> ReconcilerUtils.deleteResourceIfExists(mockClient, mockDriver, false));
      kueue.verify(() -> KueueWorkloadUtils.deleteWorkloadOf(mockClient, app));
      assertEquals(
          ApplicationStateSummary.ResourceReleased,
          app.getStatus().getCurrentState().getCurrentStateSummary());

      // proceed delete for terminated app
      deleteControl = reconciler.cleanup(app, mockContext);
      assertTrue(deleteControl.isRemoveFinalizer());
    }
  }

  @SuppressWarnings("PMD.UnusedLocalVariable")
  @Test
  void testCleanupAppTerminatedWithoutReleaseResources() {
    try (MockedConstruction<SparkAppContext> mockAppContext =
            mockConstruction(
                SparkAppContext.class,
                (mock, context) -> {
                  when(mock.getResource()).thenReturn(app);
                  when(mock.getClient()).thenReturn(mockClient);
                  when(mock.getDriverPod()).thenReturn(Optional.of(mockDriver));
                  when(mock.getDriverPodSpec()).thenReturn(mockDriver);
                  when(mock.getDriverPreResourcesSpec()).thenReturn(List.of());
                  when(mock.getDriverResourcesSpec()).thenReturn(List.of());
                });
        MockedStatic<ReconcilerUtils> utils = Mockito.mockStatic(ReconcilerUtils.class);
        MockedStatic<KueueWorkloadUtils> kueue = Mockito.mockStatic(KueueWorkloadUtils.class)) {
      // delete app
      app.setStatus(
          app.getStatus()
              .appendNewState(
                  new ApplicationState(
                      ApplicationStateSummary.TerminatedWithoutReleaseResources, "")));
      DeleteControl deleteControl = reconciler.cleanup(app, mockContext);
      assertFalse(deleteControl.isRemoveFinalizer());
      utils.verify(() -> ReconcilerUtils.deleteResourceIfExists(mockClient, mockDriver, false));
      kueue.verify(() -> KueueWorkloadUtils.deleteWorkloadOf(mockClient, app));
      assertEquals(
          ApplicationStateSummary.ResourceReleased,
          app.getStatus().getCurrentState().getCurrentStateSummary());

      // proceed delete for terminated app
      deleteControl = reconciler.cleanup(app, mockContext);
      assertTrue(deleteControl.isRemoveFinalizer());
    }
  }

  @SuppressWarnings("PMD.UnusedLocalVariable")
  @Test
  void testCleanupAppTerminatedResourceReleased() {
    try (MockedConstruction<SparkAppContext> mockAppContext =
            mockConstruction(
                SparkAppContext.class,
                (mock, context) -> {
                  when(mock.getResource()).thenReturn(app);
                  when(mock.getClient()).thenReturn(mockClient);
                  when(mock.getDriverPreResourcesSpec()).thenReturn(List.of());
                  when(mock.getDriverResourcesSpec()).thenReturn(List.of());
                });
        MockedStatic<ReconcilerUtils> utils = Mockito.mockStatic(ReconcilerUtils.class)) {
      // delete app
      app.setStatus(
          app.getStatus()
              .appendNewState(new ApplicationState(ApplicationStateSummary.ResourceReleased, "")));
      DeleteControl deleteControl = reconciler.cleanup(app, mockContext);
      assertTrue(deleteControl.isRemoveFinalizer());
      utils.verifyNoInteractions();
    }
  }

  @SuppressWarnings("PMD.UnusedLocalVariable")
  @Test
  void testCleanupKeepsFinalizerAndKueueWorkloadWhileDriverOrExecutorPodsRemain() {
    AtomicBoolean podsRemain = new AtomicBoolean(true);
    try (MockedConstruction<SparkAppContext> mockAppContext =
            mockConstruction(
                SparkAppContext.class,
                (mock, context) -> {
                  when(mock.getResource()).thenReturn(app);
                  when(mock.getClient()).thenReturn(mockClient);
                  when(mock.getDriverPod()).thenReturn(Optional.of(mockDriver));
                  when(mock.getCachedKueueWorkload()).thenReturn(Optional.of(new Workload()));
                  when(mock.hasDriverOrExecutorPods()).thenAnswer(i -> podsRemain.get());
                });
        MockedStatic<ReconcilerUtils> utils = Mockito.mockStatic(ReconcilerUtils.class);
        MockedStatic<KueueWorkloadUtils> kueue = Mockito.mockStatic(KueueWorkloadUtils.class)) {
      // delete running app whose driver is still terminating
      app.setStatus(
          app.getStatus()
              .appendNewState(new ApplicationState(ApplicationStateSummary.RunningHealthy, "")));
      DeleteControl deleteControl = reconciler.cleanup(app, mockContext);
      assertFalse(deleteControl.isRemoveFinalizer());
      assertEquals(Optional.of(2000L), deleteControl.getScheduleDelay());
      utils.verify(() -> ReconcilerUtils.deleteResourceIfExists(mockClient, mockDriver, false));
      kueue.verifyNoInteractions();
      assertEquals(
          ApplicationStateSummary.RunningHealthy,
          app.getStatus().getCurrentState().getCurrentStateSummary());

      // the pods are gone
      podsRemain.set(false);
      deleteControl = reconciler.cleanup(app, mockContext);
      assertFalse(deleteControl.isRemoveFinalizer());
      kueue.verify(() -> KueueWorkloadUtils.deleteWorkloadOf(mockClient, app));
      assertEquals(
          ApplicationStateSummary.ResourceReleased,
          app.getStatus().getCurrentState().getCurrentStateSummary());

      // proceed delete for terminated app
      deleteControl = reconciler.cleanup(app, mockContext);
      assertTrue(deleteControl.isRemoveFinalizer());
    }
  }

  @SuppressWarnings("PMD.UnusedLocalVariable")
  @Test
  void testRestartReleasesKueueWorkloadAfterPodsAreGone() throws Exception {
    app.setMetadata(new ObjectMetaBuilder().withName("app").withNamespace("default").build());
    app.setSpec(
        ApplicationSpec.builder()
            .applicationTolerations(
                ApplicationTolerations.builder()
                    .restartConfig(
                        RestartConfig.builder()
                            .restartPolicy(RestartPolicy.Always)
                            .maxRestartAttempts(1L)
                            .build())
                    .build())
            .build());
    app.setStatus(
        app.getStatus().appendNewState(new ApplicationState(ApplicationStateSummary.Failed, "")));
    AtomicBoolean podsRemain = new AtomicBoolean(true);
    List<ApplicationStateSummary> statesAtRelease = new ArrayList<>();
    try (MockedConstruction<SparkAppContext> mockAppContext =
            mockConstruction(
                SparkAppContext.class,
                (mock, context) -> {
                  when(mock.getResource()).thenReturn(app);
                  when(mock.getClient()).thenReturn(mockClient);
                  when(mock.getDriverPod()).thenReturn(Optional.of(mockDriver));
                  when(mock.getCachedKueueWorkload()).thenReturn(Optional.of(new Workload()));
                  when(mock.hasDriverOrExecutorPods()).thenAnswer(i -> podsRemain.get());
                });
        MockedStatic<ReconcilerUtils> utils = Mockito.mockStatic(ReconcilerUtils.class);
        MockedStatic<KueueWorkloadUtils> kueue = Mockito.mockStatic(KueueWorkloadUtils.class)) {
      kueue
          .when(() -> KueueWorkloadUtils.deleteWorkloadOf(mockClient, app))
          .thenAnswer(
              i ->
                  statesAtRelease.add(
                      app.getStatus().getCurrentState().getCurrentStateSummary()));

      // the failed attempt waits for its driver and executors to be gone
      reconciler.reconcile(app, mockContext);
      assertTrue(statesAtRelease.isEmpty());
      assertEquals(
          ApplicationStateSummary.Failed,
          app.getStatus().getCurrentState().getCurrentStateSummary());

      // the Workload is released before the next attempt is scheduled, since it would otherwise
      // find the admitted Workload of the same name
      podsRemain.set(false);
      reconciler.reconcile(app, mockContext);
      assertEquals(List.of(ApplicationStateSummary.Failed), statesAtRelease);
      assertEquals(
          ApplicationStateSummary.ScheduledToRestart,
          app.getStatus().getCurrentState().getCurrentStateSummary());
    }
  }

  @SuppressWarnings("PMD.UnusedLocalVariable")
  @Test
  void testReconcileClientModeAppDoesNotLoop() throws Exception {
    app.getSpec().setDeploymentMode(DeploymentMode.ClientMode);
    try (MockedConstruction<SparkAppContext> mockAppContext =
        mockConstruction(
            SparkAppContext.class,
            (mock, context) -> {
              when(mock.getResource()).thenReturn(app);
              when(mock.getClient()).thenReturn(mockClient);
            })) {
      // Submitted moves to Failed once.
      reconciler.reconcile(app, mockContext);
      assertEquals(
          ApplicationStateSummary.Failed,
          app.getStatus().getCurrentState().getCurrentStateSummary());

      // A Failed application terminates as usual instead of failing again.
      reconciler.reconcile(app, mockContext);
      assertEquals(
          List.of(
              ApplicationStateSummary.Submitted,
              ApplicationStateSummary.Failed,
              ApplicationStateSummary.ResourceReleased),
          app.getStatus().getStateTransitionHistory().values().stream()
              .map(ApplicationState::getCurrentStateSummary)
              .toList());
      verify(mockRecorder, times(2)).persistStatus(any(), any());

      // A terminated application neither persists a new status nor requeues.
      var control = reconciler.reconcile(app, mockContext);
      assertTrue(control.getScheduleDelay().isEmpty());
      verify(mockRecorder, times(2)).persistStatus(any(), any());
    }
  }

  @SuppressWarnings("PMD.UnusedLocalVariable")
  @Test
  void testCleanupClientModeApp() {
    app.getSpec().setDeploymentMode(DeploymentMode.ClientMode);
    try (MockedConstruction<SparkAppContext> mockAppContext =
        mockConstruction(
            SparkAppContext.class,
            (mock, context) -> {
              when(mock.getResource()).thenReturn(app);
              when(mock.getClient()).thenReturn(mockClient);
            })) {
      // delete app which failed the validation
      app.setStatus(
          app.getStatus().appendNewState(new ApplicationState(ApplicationStateSummary.Failed, "")));
      DeleteControl deleteControl = reconciler.cleanup(app, mockContext);
      assertFalse(deleteControl.isRemoveFinalizer());
      assertEquals(
          ApplicationStateSummary.ResourceReleased,
          app.getStatus().getCurrentState().getCurrentStateSummary());

      // proceed delete for terminated app
      deleteControl = reconciler.cleanup(app, mockContext);
      assertTrue(deleteControl.isRemoveFinalizer());
    }
  }

    @SuppressWarnings("unchecked")
    private NamespaceableResource<Pod> mockSecondaryResource(Pod pod) {
        NamespaceableResource<Pod> mockResource = mock(NamespaceableResource.class);
        when(mockClient.resource(pod)).thenReturn(mockResource);
        return mockResource;
    }

    private void setFastBackoff(long initialBackoffMillis) {
        setConfigKey(API_SECONDARY_RESOURCE_CREATE_MAX_ATTEMPTS, 3L);
        setConfigKey(API_SECONDARY_RESOURCE_CREATE_INITIAL_BACKOFF_MILLIS, initialBackoffMillis);
        setConfigKey(API_SECONDARY_RESOURCE_CREATE_MAX_BACKOFF_MILLIS, 10000L);
        setConfigKey(API_SECONDARY_RESOURCE_CREATE_BACKOFF_JITTER_MILLIS, 0L);
        setConfigKey(API_SECONDARY_RESOURCE_CREATE_BACKOFF_MULTIPLIER, 2.0);
    }

    private void restoreBackoffDefaults(
            long maxAttempts,
            long initialBackoff,
            long maxBackoff,
            long jitter,
            double multiplier) {
        setConfigKey(API_SECONDARY_RESOURCE_CREATE_MAX_ATTEMPTS, maxAttempts);
        setConfigKey(API_SECONDARY_RESOURCE_CREATE_INITIAL_BACKOFF_MILLIS, initialBackoff);
        setConfigKey(API_SECONDARY_RESOURCE_CREATE_MAX_BACKOFF_MILLIS, maxBackoff);
        setConfigKey(API_SECONDARY_RESOURCE_CREATE_BACKOFF_JITTER_MILLIS, jitter);
        setConfigKey(API_SECONDARY_RESOURCE_CREATE_BACKOFF_MULTIPLIER, multiplier);
    }

    private Pod buildTestPod(String name) {
        return new PodBuilder()
                .withNewMetadata()
                .withName(name)
                .withNamespace("default")
                .endMetadata()
                .build();
    }

    @Test
    void secondaryResourceCreationRetriesWithBackoffOnConflict() {
        long savedMaxAttempts = API_SECONDARY_RESOURCE_CREATE_MAX_ATTEMPTS.getValue();
        long savedInitialBackoff = API_SECONDARY_RESOURCE_CREATE_INITIAL_BACKOFF_MILLIS.getValue();
        long savedMaxBackoff = API_SECONDARY_RESOURCE_CREATE_MAX_BACKOFF_MILLIS.getValue();
        long savedJitter = API_SECONDARY_RESOURCE_CREATE_BACKOFF_JITTER_MILLIS.getValue();
        double savedMultiplier = API_SECONDARY_RESOURCE_CREATE_BACKOFF_MULTIPLIER.getValue();
        try {
            // 1000ms initial backoff stays within the default 3000ms blocking threshold, so the
            // retry sleeps in place and succeeds on the second attempt.
            setFastBackoff(1000L);
            Pod pod = buildTestPod("backoff-conflict-inline-pod");
            NamespaceableResource<Pod> mockResource = mockSecondaryResource(pod);
            KubernetesClientException conflict =
                    new KubernetesClientException("conflict", HTTP_CONFLICT, null);
            when(mockResource.get()).thenReturn(null);
            when(mockResource.create()).thenThrow(conflict).thenReturn(pod);

            long start = System.nanoTime();
            Optional<Pod> result = ReconcilerUtils.getOrCreateSecondaryResource(mockClient, pod);
            long elapsedMillis = (System.nanoTime() - start) / 1_000_000;

            assertTrue(result.isPresent());
            assertTrue(elapsedMillis >= 1000L,
                    "Expected in-place backoff sleep of at least 1000ms, but was: "
                            + elapsedMillis + "ms");
            verify(mockResource, times(2)).create();
        } finally {
            restoreBackoffDefaults(
                    savedMaxAttempts,
                    savedInitialBackoff,
                    savedMaxBackoff,
                    savedJitter,
                    savedMultiplier);
        }
    }

    @Test
    void secondaryResourceCreationParksOnConflictAboveBlockingThreshold() {
        long savedMaxAttempts = API_SECONDARY_RESOURCE_CREATE_MAX_ATTEMPTS.getValue();
        long savedInitialBackoff = API_SECONDARY_RESOURCE_CREATE_INITIAL_BACKOFF_MILLIS.getValue();
        long savedMaxBackoff = API_SECONDARY_RESOURCE_CREATE_MAX_BACKOFF_MILLIS.getValue();
        long savedJitter = API_SECONDARY_RESOURCE_CREATE_BACKOFF_JITTER_MILLIS.getValue();
        double savedMultiplier = API_SECONDARY_RESOURCE_CREATE_BACKOFF_MULTIPLIER.getValue();
        try {
            // The 5000ms initial backoff exceeds the default blocking threshold, so the retry is
            // parked via a requeue instead of blocking the reconciler thread with Thread.sleep.
            setFastBackoff(5000L);
            Pod pod = buildTestPod("backoff-conflict-park-pod");
            NamespaceableResource<Pod> mockResource = mockSecondaryResource(pod);
            KubernetesClientException conflict =
                    new KubernetesClientException("conflict", HTTP_CONFLICT, null);
            when(mockResource.get()).thenReturn(null);
            when(mockResource.create()).thenThrow(conflict).thenReturn(pod);

            SecondaryResourceBackoffException ex =
                    assertThrows(
                            SecondaryResourceBackoffException.class,
                            () -> ReconcilerUtils.getOrCreateSecondaryResource(mockClient, pod));
            assertTrue(ex.getRequeueAfter().toMillis() >= 5000L,
                    "Expected requeue delay of at least 5000ms, but was: "
                            + ex.getRequeueAfter().toMillis() + "ms");
            verify(mockResource, times(1)).create();
        } finally {
            restoreBackoffDefaults(
                    savedMaxAttempts,
                    savedInitialBackoff,
                    savedMaxBackoff,
                    savedJitter,
                    savedMultiplier);
        }
    }

  @Test
  void updateErrorStatusWarnsWithReconcileError() {
    when(mockContext.eventRecorder()).thenReturn(mockEventRecorder);
    var failure =
        new RuntimeException("request failed", new IllegalStateException("bad config"));

    var control = reconciler.updateErrorStatus(app, mockContext, failure);

    assertThat(control.getResource()).isEmpty();
    var event = captureRecordedEvent();
    assertThat(event.type()).isEqualTo(EventType.WARNING);
    assertThat(event.reason()).isEqualTo(EventUtils.REASON_RECONCILE_ERROR);
    // The full prefix, so a kind copy-paste from the cluster reconciler would fail here.
    assertThat(event.message())
        .startsWith("Spark App Reconciliation failed.")
        .contains("RuntimeException: request failed")
        .contains("caused by: IllegalStateException: bad config");
  }

  @Test
  void updateErrorStatusPublishesOnARetryToo() {
    when(mockContext.eventRecorder()).thenReturn(mockEventRecorder);
    var retryInfo = mock(RetryInfo.class);
    when(retryInfo.getAttemptCount()).thenReturn(1);
    when(mockContext.getRetryInfo()).thenReturn(Optional.of(retryInfo));

    reconciler.updateErrorStatus(app, mockContext, new RuntimeException("boom"));

    // The event write is not retried, so a retry attempt recovers a write which a struggling API
    // server dropped, while the recorder drops an unchanged repeat within the minimum interval.
    assertThat(captureRecordedEvent().reason()).isEqualTo(EventUtils.REASON_RECONCILE_ERROR);
  }

  @Test
  void cleanupFailureWarnsWithCleanupError() {
    when(mockContext.eventRecorder()).thenReturn(mockEventRecorder);
    var failure = new IllegalStateException("cannot build spec");
    try (MockedConstruction<SparkAppContext> ignored =
        mockConstruction(
            SparkAppContext.class, (mock, ctx) -> when(mock.getResource()).thenThrow(failure))) {

      assertThatThrownBy(() -> reconciler.cleanup(app, mockContext)).isSameAs(failure);
    }

    var event = captureRecordedEvent();
    assertThat(event.reason()).isEqualTo(EventUtils.REASON_CLEANUP_ERROR);
    assertThat(event.message())
        .startsWith("Spark App Cleanup failed, the resource cannot finish deleting.")
        .contains("IllegalStateException: cannot build spec");
  }

  private EventRecord captureRecordedEvent() {
    ArgumentCaptor<EventRecord> captor = ArgumentCaptor.forClass(EventRecord.class);
    verify(mockEventRecorder, times(1)).record(captor.capture());
    return captor.getValue();
  }

  @Test
  @SuppressWarnings({"rawtypes", "unchecked"})
  void kueueWorkloadInformerIsRegisteredOnlyWhenEnabled() {
    EventSourceContext<SparkApplication> eventSourceContext = mock(EventSourceContext.class);
    List<InformerEventSourceConfiguration<?>> configs = new ArrayList<>();
    try (MockedConstruction<InformerEventSource> ignored =
        mockConstruction(
            InformerEventSource.class,
            (mock, ctx) ->
                configs.add((InformerEventSourceConfiguration<?>) ctx.arguments().get(0)))) {
      assertEquals(1, reconciler.prepareEventSources(eventSourceContext).size());
      assertEquals(List.of(Pod.class), configs.stream().map(c -> c.getResourceClass()).toList());

      configs.clear();
      setConfigKey(SparkOperatorConf.KUEUE_ENABLED, true);
      assertEquals(2, reconciler.prepareEventSources(eventSourceContext).size());
      assertEquals(
          List.of(Pod.class, Workload.class),
          configs.stream().map(c -> c.getResourceClass()).toList());

      InformerEventSourceConfiguration<Workload> workloadConfig =
          (InformerEventSourceConfiguration<Workload>) configs.get(1);
      assertEquals(
          LABEL_SPARK_APPLICATION_NAME, workloadConfig.getInformerConfig().getLabelSelector());
      SparkApplication owner = new SparkApplication();
      owner.setMetadata(new ObjectMetaBuilder().withName("app-1").withNamespace("default").build());
      Workload workload = new Workload();
      workload.setMetadata(
          new ObjectMetaBuilder()
              .withName("workload-1")
              .withNamespace("default")
              .withLabels(Map.of(LABEL_SPARK_APPLICATION_NAME, "app-1"))
              .withOwnerReferences(ModelUtils.buildOwnerReferenceTo(owner))
              .build());
      assertEquals(
          Set.of(new ResourceID("app-1", "default")),
          workloadConfig.getSecondaryToPrimaryMapper().toPrimaryResourceIDs(workload));
      // Not by the name label, which the Workload of a cluster labeled after an app copies
      SparkCluster cluster = new SparkCluster();
      cluster.setMetadata(
          new ObjectMetaBuilder().withName("cluster-1").withNamespace("default").build());
      Workload clusterWorkload = new Workload();
      clusterWorkload.setMetadata(
          new ObjectMetaBuilder()
              .withName("workload-2")
              .withNamespace("default")
              .withLabels(Map.of(LABEL_SPARK_APPLICATION_NAME, "app-1"))
              .withOwnerReferences(ModelUtils.buildOwnerReferenceTo(cluster))
              .build());
      assertEquals(
          Set.of(),
          workloadConfig.getSecondaryToPrimaryMapper().toPrimaryResourceIDs(clusterWorkload));

      // Only an admission change or a deletion of a Workload triggers a reconciliation
      InformerConfiguration<Workload> informerConfig = workloadConfig.getInformerConfig();
      Workload admitted = new Workload();
      admitted.setMetadata(workload.getMetadata());
      admitted.setStatus(
          WorkloadStatus.builder()
              .conditions(
                  List.of(new ConditionBuilder().withType("Admitted").withStatus("True").build()))
              .build());
      assertFalse(informerConfig.getOnAddFilter().accept(workload));
      assertTrue(informerConfig.getOnUpdateFilter().accept(admitted, workload));
      assertFalse(informerConfig.getOnUpdateFilter().accept(workload, workload));
      assertNull(informerConfig.getOnDeleteFilter());
    } finally {
      setConfigKey(SparkOperatorConf.KUEUE_ENABLED, false);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void stepsRecordDriverCompletedBeforeFirstObservationAsSucceededOnly(boolean suspend) {
    app.setMetadata(new ObjectMetaBuilder().withName("app").withNamespace("default").build());
    app.setSpec(new ApplicationSpec());
    // Even if suspended, the attempt ends as usual rather than being run again on resume
    app.getSpec().setSuspend(suspend);
    Pod driver =
        new PodBuilder()
            .withNewMetadata()
            .withName("app-driver")
            .withNamespace("default")
            .withLabels(Utils.driverLabels(app))
            .endMetadata()
            .withNewStatus()
            .withPhase("Succeeded")
            .addNewContainerStatus()
            .withName("spark-kubernetes-driver")
            .withReady(false)
            .withRestartCount(0)
            .withNewState()
            .withNewTerminated()
            .withExitCode(0)
            .endTerminated()
            .endState()
            .endContainerStatus()
            .endStatus()
            .build();
    when(mockContext.getSecondaryResourcesAsStream(Pod.class))
        .thenAnswer(invocation -> Stream.of(driver));
    SparkAppStatusRecorder recorder = mock(SparkAppStatusRecorder.class);
    when(recorder.persistStatus(any(SparkAppContext.class), any(ApplicationStatus.class)))
        .thenAnswer(
            invocation -> {
              app.setStatus(invocation.getArgument(1));
              return true;
            });

    for (ApplicationStateSummary summary :
        List.of(
            ApplicationStateSummary.DriverRequested,
            ApplicationStateSummary.DriverStarted,
            ApplicationStateSummary.RunningHealthy)) {
      app.setStatus(new ApplicationStatus().appendNewState(new ApplicationState(summary, "")));
      int previousSize = app.getStatus().getStateTransitionHistory().size();
      SparkAppContext context = new SparkAppContext(app, mockContext, mockWorker);
      // Run the steps selected by the reconciler until one completes the reconciliation
      for (AppReconcileStep step : reconciler.getReconcileSteps(app)) {
        if (step.reconcile(context, recorder).isCompleted()) {
          break;
        }
      }
      assertEquals(
          List.of(ApplicationStateSummary.Succeeded),
          app.getStatus().getStateTransitionHistory().values().stream()
              .skip(previousSize)
              .map(ApplicationState::getCurrentStateSummary)
              .toList(),
          summary.name());
    }
  }

  @Test
  void suspendStepRunsLastOnceTheDriverIsRequestedAndAloneWhileSuspended() {
    for (ApplicationStateSummary summary : ApplicationStateSummary.values()) {
      app.setStatus(new ApplicationStatus().appendNewState(new ApplicationState(summary, "")));
      List<AppReconcileStep> steps = reconciler.getReconcileSteps(app);
      if (summary == ApplicationStateSummary.Suspended) {
        // Not handled as an unknown state, which would fail the application
        assertEquals(
            List.of(AppValidateStep.class, AppCleanUpStep.class, AppSuspendStep.class),
            steps.stream().map(Object::getClass).toList());
      } else {
        boolean expected = DRIVER_REQUESTED_STATES.contains(summary);
        // After the observers, so that a driver which completed meanwhile is recorded rather than
        // suspended, by spec.suspend or by a Kueue eviction, and run again when the application is
        // resumed. Before the driver is requested, AppInitStep handles both itself.
        assertEquals(
            expected, steps.get(steps.size() - 1) instanceof AppSuspendStep, summary.name());
        assertEquals(
            expected ? 1 : 0,
            steps.stream().filter(AppSuspendStep.class::isInstance).count(),
            summary.name());
      }
    }
  }
}
