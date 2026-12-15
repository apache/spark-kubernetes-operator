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

import static org.apache.spark.k8s.operator.config.SparkOperatorConf.KUEUE_ENABLED;
import static org.apache.spark.k8s.operator.reconciler.ReconcileProgress.completeAndDefaultRequeue;
import static org.apache.spark.k8s.operator.reconciler.ReconcileProgress.completeAndImmediateRequeue;
import static org.apache.spark.k8s.operator.reconciler.ReconcileProgress.proceed;
import static org.apache.spark.k8s.operator.utils.SparkExceptionUtils.buildGeneralErrorMessage;
import static org.apache.spark.k8s.operator.utils.Utils.driverLabels;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.SortedMap;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.client.KubernetesClientException;
import lombok.extern.slf4j.Slf4j;

import org.apache.spark.k8s.operator.Constants;
import org.apache.spark.k8s.operator.SparkApplication;
import org.apache.spark.k8s.operator.context.SparkAppContext;
import org.apache.spark.k8s.operator.decorators.DriverResourceDecorator;
import org.apache.spark.k8s.operator.kueue.KueueWorkloadFactory;
import org.apache.spark.k8s.operator.kueue.KueueWorkloadUtils;
import org.apache.spark.k8s.operator.kueue.v1beta2.Workload;
import org.apache.spark.k8s.operator.reconciler.ReconcileProgress;
import org.apache.spark.k8s.operator.spec.RestartConfig;
import org.apache.spark.k8s.operator.status.ApplicationAttemptSummary;
import org.apache.spark.k8s.operator.status.ApplicationState;
import org.apache.spark.k8s.operator.status.ApplicationStateSummary;
import org.apache.spark.k8s.operator.status.ApplicationStatus;
import org.apache.spark.k8s.operator.utils.EventUtils;
import org.apache.spark.k8s.operator.utils.ReconcilerUtils;
import org.apache.spark.k8s.operator.utils.SparkAppStatusRecorder;
import org.apache.spark.k8s.operator.utils.ZonePinningUtils;

/** Request all driver and its resources when starting an attempt. */
@Slf4j
public final class AppInitStep extends AppReconcileStep {
  /**
   * Reconciles the application initialization step, creating driver and associated resources.
   *
   * @param context The SparkAppContext for the application.
   * @param statusRecorder The SparkAppStatusRecorder for recording status updates.
   * @return The ReconcileProgress indicating the next step.
   */
  @Override
  public ReconcileProgress reconcile(
      SparkAppContext context, SparkAppStatusRecorder statusRecorder) {
    ApplicationState currentState = context.getResource().getStatus().getCurrentState();
    if (!currentState.getCurrentStateSummary().isInitializing()) {
      return proceed();
    }
    SparkApplication app = context.getResource();
    // Set when the suspend check finds the driver requested, so that it is not looked up again
    boolean driverRequested = false;
    if (app.getSpec().isSuspend()) {
      try {
        driverRequested = isDriverRequested(context);
      } catch (KubernetesClientException e) {
        // Whether a driver of this attempt is live is unknown, not answered. Holding would claim
        // in an event that none was requested, and would do so for the whole suspend hold
        // interval. It would also release the Kueue quota of a running driver, so look again with
        // the steady-state interval instead.
        log.warn("Failed to verify the driver pod of a suspended application, will retry.", e);
        return completeAndDefaultRequeue();
      }
      if (!driverRequested) {
        return SuspendUtils.holdForSuspend(context, "driver");
      }
    }
    // Only a restarted attempt waits for the restart backoff, while the attempt which a suspended
    // application starts on resume is Submitted.
    if (ApplicationStateSummary.ScheduledToRestart == currentState.getCurrentStateSummary()
        && app.getStatus().getPreviousAttemptSummary() != null) {
      Instant lastTransitionTime = Instant.parse(currentState.getLastTransitionTime());
      ApplicationAttemptSummary attemptSummary = app.getStatus().getPreviousAttemptSummary();
      SortedMap<Long, ApplicationState> attemptHistory = attemptSummary.getStateTransitionHistory();
      final ApplicationState lastState;
      if (attemptHistory != null && !attemptHistory.isEmpty()) {
        lastState = attemptHistory.get(attemptHistory.lastKey());
      } else {
        // Non-trim mode: previousAttemptSummary carries null stateTransitionHistory.
        // Fall back to the main history and pick the state entered just before the current
        // initializing state (which is the stopping state that triggered the restart).
        NavigableMap<Long, ApplicationState> mainNav =
            (NavigableMap<Long, ApplicationState>) app.getStatus().getStateTransitionHistory();
        Map.Entry<Long, ApplicationState> prevEntry = mainNav.lowerEntry(mainNav.lastKey());
        lastState = prevEntry != null ? prevEntry.getValue() : mainNav.lastEntry().getValue();
      }
      RestartConfig restartConfig =
          app.getSpec().getApplicationTolerations().getRestartConfig();
      assert restartConfig != null : "restartConfig must not be null";
      Instant restartTime =
          lastTransitionTime.plusMillis(
              restartConfig.getEffectiveRestartBackoffMillis(
                  lastState.getCurrentStateSummary()));
      Instant now = Instant.now();
      if (restartTime.isAfter(now)) {
        return ReconcileProgress.completeAndRequeueAfter(Duration.between(now, restartTime));
      }
    }
    if (ZonePinningUtils.isAnnotationIgnored(app)) {
      warnZoneAnnotationIgnored(context);
    }
    Optional<String> zone = Optional.empty();
    try {
      Optional<ReconcileProgress> kueueHold = holdForKueueAdmission(context, app, driverRequested);
      if (kueueHold.isPresent()) {
        return kueueHold.get();
      }
      if (ZonePinningUtils.needsZone(app)) {
        try {
          driverRequested = driverRequested || isDriverRequested(context);
        } catch (KubernetesClientException e) {
          // Pinning an attempt whose driver is running unpinned would record a wrong zone
          log.warn("Failed to check whether the driver exists before pinning it to a zone.", e);
          return completeAndDefaultRequeue();
        }
        if (!driverRequested) {
          zone = ZonePinningUtils.chooseZone(app, context.getCachedApplications());
        }
      }
      if (zone.isEmpty()) {
        Optional<ReconcileProgress> failure = requestDriverResources(context, statusRecorder);
        if (failure.isPresent()) {
          return failure.get();
        }
      }
    } catch (Exception e) {
      if (log.isErrorEnabled()) {
        log.error("Failed to request driver resource.", e);
      }
      String errorMessage =
          Constants.SCHEDULE_FAILURE_MESSAGE + " StackTrace: " + buildGeneralErrorMessage(e);
      ApplicationStatus updatedStatus =
          context
              .getResource()
              .getStatus()
              .appendNewState(
                  new ApplicationState(ApplicationStateSummary.SchedulingFailure, errorMessage));
      // The status keeps the stack trace, while the event, which reaches more readers, only
      // describes the failure, like the other warning events.
      if (!statusRecorder.persistStatus(
          context,
          updatedStatus,
          Constants.SCHEDULE_FAILURE_MESSAGE + " " + EventUtils.describe(e))) {
        log.warn("Failed to persist status, will retry status update in next reconcile attempt");
      }
      return completeAndImmediateRequeue();
    }
    if (zone.isPresent()) {
      return pinToZone(context, statusRecorder, zone.get());
    }
    ApplicationStatus updatedStatus =
        context
            .getResource()
            .getStatus()
            .appendNewState(
                new ApplicationState(
                    ApplicationStateSummary.DriverRequested, Constants.DRIVER_REQUESTED_MESSAGE));
    return attemptStatusUpdate(context, statusRecorder, updatedStatus, completeAndDefaultRequeue());
  }

  /**
   * Requests the driver and its resources.
   *
   * @param context The SparkAppContext for the application.
   * @param statusRecorder The SparkAppStatusRecorder for recording status updates.
   * @return The progress to return if a resource cannot be created, or empty to proceed.
   */
  private Optional<ReconcileProgress> requestDriverResources(
      SparkAppContext context, SparkAppStatusRecorder statusRecorder) {
    List<HasMetadata> preResourcesSpec = context.getDriverPreResourcesSpec();
    for (HasMetadata resource : preResourcesSpec) {
      Optional<HasMetadata> createdResource =
          ReconcilerUtils.getOrCreateSecondaryResource(context.getClient(), resource);
      if (createdResource.isEmpty()) {
        return Optional.of(
            appendStateAndImmediateRequeue(
                context, statusRecorder, creationFailureState(resource)));
      }
    }
    Optional<Pod> driverPod =
        ReconcilerUtils.getOrCreateSecondaryResource(
            context.getClient(), context.getDriverPodSpec());
    if (driverPod.isPresent()) {
      DriverResourceDecorator decorator = new DriverResourceDecorator(driverPod.get());
      preResourcesSpec.forEach(decorator::decorate);
      context.getClient().resourceList(preResourcesSpec).forceConflicts().serverSideApply();
      List<HasMetadata> driverResources = context.getDriverResourcesSpec();
      driverResources.forEach(decorator::decorate);
      for (HasMetadata resource : driverResources) {
        Optional<HasMetadata> createdResource =
            ReconcilerUtils.getOrCreateSecondaryResource(context.getClient(), resource);
        if (createdResource.isEmpty()) {
          return Optional.of(
              appendStateAndImmediateRequeue(
                  context, statusRecorder, creationFailureState(resource)));
        }
      }
    }
    return Optional.empty();
  }

  /**
   * Records the zone chosen for the current attempt in the status before any driver resource is
   * requested, so that every resource spec built for the attempt from then on, which the driver
   * and the executor pod template are created from, gets the same zone. The driver is requested in
   * the next reconcile, which reads the recorded zone, since the resource spec of this context may
   * have been built without it already. It runs outside the SchedulingFailure handling of the
   * driver request, so that a failure to persist the zone is retried rather than failing the
   * application.
   *
   * @param context The SparkAppContext for the application.
   * @param statusRecorder The SparkAppStatusRecorder for recording status updates.
   * @param zone The zone chosen for the current attempt.
   * @return The progress which requeues the application right away.
   */
  private ReconcileProgress pinToZone(
      SparkAppContext context, SparkAppStatusRecorder statusRecorder, String zone) {
    SparkApplication app = context.getResource();
    ApplicationStatus updatedStatus = app.getStatus().pinCurrentAttemptToZone(zone);
    if (!statusRecorder.persistStatus(context, updatedStatus)) {
      log.warn("Failed to persist the zone of the attempt, will retry in next reconcile attempt");
      return completeAndImmediateRequeue();
    }
    EventUtils.normal(
        context.getEventRecorder(),
        EventUtils.REASON_ZONE_PINNED,
        "Pinned the driver and executors of attempt "
            + app.getStatus().getCurrentAttemptSummary().getAttemptInfo().getId()
            + " to zone "
            + zone
            + ".");
    return completeAndImmediateRequeue();
  }

  /**
   * Reports that the zone annotation of an application queued through Kueue is ignored, since
   * Kueue owns the placement of a queued application. The annotation is set by the author of the
   * application, so the event is the only signal that it is not pinned.
   *
   * @param context The SparkAppContext for the application.
   */
  private static void warnZoneAnnotationIgnored(SparkAppContext context) {
    EventUtils.warn(
        context.getEventRecorder(),
        EventUtils.REASON_ZONE_ANNOTATION_IGNORED,
        "The "
            + Constants.ANNOTATION_ZONE
            + " annotation is ignored because the SparkApplication is queued through Kueue, "
            + "which decides its placement.");
  }

  /**
   * Requests the Kueue admission of an application labeled with a queue name. Like the suspend
   * hold, a driver requested before must not be left unobserved, so only the flavors which Kueue
   * assigned to it are applied again then.
   * An unsupported spec fails to build the Workload, which the caller turns into SchedulingFailure.
   * Unlike the driver resources, an API failure of the admission request is retried, see {@link
   * KueueWorkloadUtils#holdForAdmission}. An application without the label releases the Workload
   * left pending from before the label was removed instead, or applies the flavors of the one
   * admitted before to a driver requested before, see {@link
   * KueueWorkloadUtils#handleDequeuedWorkload}.
   *
   * @param context The SparkAppContext for the application.
   * @param app The SparkApplication.
   * @param driverRequested Whether the driver was found requested already in this reconcile, e.g.
   *     by the suspend check, so that it is not looked up again.
   * @return The progress to return while the admission is not granted, or empty to proceed.
   */
  private Optional<ReconcileProgress> holdForKueueAdmission(
      SparkAppContext context, SparkApplication app, boolean driverRequested) {
    try {
      if (!KueueWorkloadFactory.hasQueueName(app)) {
        return KueueWorkloadUtils.handleDequeuedWorkload(
            context, () -> driverRequested || isDriverRequested(context));
      }
      if (!KUEUE_ENABLED.getValue()) {
        KueueWorkloadUtils.warnQueueNameIgnored(context);
        return Optional.empty();
      }
      if (driverRequested || isDriverRequested(context)) {
        // The driver resources are applied again in this reconcile, so the flavors of the Workload
        // which was admitted before are resolved again instead of dropping them from the resources.
        return KueueWorkloadUtils.applyAdmittedPodSetInfos(context);
      }
    } catch (KubernetesClientException e) {
      // Requesting the admission of a driver which is already running would be wrong, so the
      // lookup is retried rather than failing the application with the terminal
      // SchedulingFailure, and it is reported like the admission request it precedes.
      return Optional.of(
          KueueWorkloadUtils.retryAfterRequestFailure(
              context,
              e,
              "Failed to check whether the driver exists before requesting Kueue admission"));
    }
    return KueueWorkloadUtils.holdForAdmission(
        context, KueueWorkloadFactory.buildWorkload(app), "driver");
  }

  /**
   * Checks whether the driver pod of the current attempt has already been requested. This covers
   * the case where the driver was created but the status update to DriverRequested failed, so that
   * a suspended application still completes its initialization instead of being held with a live
   * driver. See {@link SparkAppContext#getCurrentAttemptDriverPod()} for how a pod left
   * from a previous attempt is told apart. The informer cache may not have seen a driver created
   * in the previous reconcile yet, so a driver missing from it is looked up on the API server as
   * well if the Kueue Workload is still admitted and either the application is suspended or the
   * Workload is evicted or deactivated, since that Workload would be released or held under the
   * driver, which is requested only after the admission. Otherwise, the driver spec is not built
   * for the lookup. Like a cached pod, the one found there counts only if it is a live driver pod,
   * see {@link SparkAppContext#isLiveDriverPod}, so that a pod of another application with the
   * same name is not taken for the driver.
   *
   * <p>A driver spec which cannot be built for that lookup fails the check, unless the application
   * is suspended and the API server has no live driver pod of it: such an application is held as
   * it was before the lookup, which releases the Workload, rather than failing every reconcile
   * while it keeps the quota. The spec built for a cached driver, see {@link
   * SparkAppContext#getCurrentAttemptDriverPod()}, always fails the check, since that driver may
   * be running. Except for a KubernetesClientException, which the callers retry, the failure then
   * throws out of the reconcile of a suspended application, which JOSDK retries, while any other
   * application ends in SchedulingFailure.
   *
   * @param context The SparkAppContext for the application.
   * @return True if the driver pod of the current attempt exists, false otherwise.
   * @throws KubernetesClientException if the lookup fails, so that a running driver is not
   *     mistaken for one that was never requested.
   */
  private boolean isDriverRequested(SparkAppContext context) {
    if (context.getCurrentAttemptDriverPod().isPresent()) {
      return true;
    }
    SparkApplication app = context.getResource();
    boolean suspended = app.getSpec().isSuspend();
    Optional<Workload> workload = context.getCachedKueueWorkload();
    if (workload.isEmpty()
        || !KueueWorkloadUtils.isAdmitted(workload.get())
        || (!suspended
            && KueueWorkloadUtils.findEviction(workload.get()).isEmpty()
            && !KueueWorkloadUtils.isDeactivated(workload.get()))) {
      return false;
    }
    Pod driverPodSpec;
    try {
      driverPodSpec = context.getDriverPodSpec();
    } catch (Exception e) {
      if (!suspended || hasLiveDriverPod(context, app)) {
        throw e;
      }
      log.warn("Failed to build the driver spec of a suspended application, holding it.", e);
      return false;
    }
    Pod driverPod = context.getClient().resource(driverPodSpec).get();
    return driverPod != null && SparkAppContext.isLiveDriverPod(app, driverPod);
  }

  /**
   * Checks whether the API server has a live driver pod of the application, whatever its name,
   * which is taken from the driver spec otherwise. It is listed only when that spec cannot be
   * built, so that a suspended application is not held while its driver may be running.
   *
   * @param context The SparkAppContext for the application.
   * @param app The SparkApplication.
   * @return True if a driver pod of the application which is not being deleted exists.
   * @throws KubernetesClientException if the pods cannot be listed.
   */
  private static boolean hasLiveDriverPod(SparkAppContext context, SparkApplication app) {
    return context
        .getClient()
        .pods()
        .inNamespace(app.getMetadata().getNamespace())
        .withLabels(driverLabels(app))
        .list()
        .getItems()
        .stream()
        .anyMatch(pod -> SparkAppContext.isLiveDriverPod(app, pod));
  }

  /**
   * Creates an ApplicationState indicating a scheduling failure due to resource creation failure.
   *
   * @param failedResource The resource that failed to be created.
   * @return An ApplicationState object representing the creation failure.
   */
  private ApplicationState creationFailureState(HasMetadata failedResource) {
    return new ApplicationState(
        ApplicationStateSummary.SchedulingFailure,
        "Failed to request resource for driver with kind: "
            + failedResource.getKind()
            + ", name: "
            + failedResource.getMetadata().getName());
  }
}
