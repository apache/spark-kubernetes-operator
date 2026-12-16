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

import static org.apache.spark.k8s.operator.Constants.LABEL_SPARK_CLUSTER_NAME;
import static org.apache.spark.k8s.operator.config.SparkOperatorConf.KUEUE_ENABLED;
import static org.apache.spark.k8s.operator.reconciler.ReconcileProgress.completeAndDefaultRequeue;
import static org.apache.spark.k8s.operator.utils.Utils.basicLabelSecondaryToPrimaryMapper;

import java.util.ArrayList;
import java.util.List;

import io.fabric8.kubernetes.api.model.Pod;
import io.javaoperatorsdk.operator.api.config.informer.InformerEventSourceConfiguration;
import io.javaoperatorsdk.operator.api.reconciler.Cleaner;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.ControllerConfiguration;
import io.javaoperatorsdk.operator.api.reconciler.DeleteControl;
import io.javaoperatorsdk.operator.api.reconciler.ErrorStatusUpdateControl;
import io.javaoperatorsdk.operator.api.reconciler.EventSourceContext;
import io.javaoperatorsdk.operator.api.reconciler.Reconciler;
import io.javaoperatorsdk.operator.api.reconciler.UpdateControl;
import io.javaoperatorsdk.operator.processing.event.source.EventSource;
import io.javaoperatorsdk.operator.processing.event.source.informer.InformerEventSource;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.apache.spark.k8s.operator.SparkCluster;
import org.apache.spark.k8s.operator.SparkClusterSubmissionWorker;
import org.apache.spark.k8s.operator.context.SparkClusterContext;
import org.apache.spark.k8s.operator.kueue.KueueWorkloadUtils;
import org.apache.spark.k8s.operator.kueue.v1beta2.Workload;
import org.apache.spark.k8s.operator.metrics.healthcheck.SentinelManager;
import org.apache.spark.k8s.operator.reconciler.reconcilesteps.*;
import org.apache.spark.k8s.operator.utils.EventUtils;
import org.apache.spark.k8s.operator.utils.LoggingUtils;
import org.apache.spark.k8s.operator.utils.ReconcilerUtils;
import org.apache.spark.k8s.operator.utils.SecondaryResourceRetryTracker;
import org.apache.spark.k8s.operator.utils.SparkClusterStatusRecorder;

/**
 * Reconciler for Spark Cluster. Performs sanity check on the cluster, identify the reconcile steps
 * based on status and execute the steps.
 */
@ControllerConfiguration
@Slf4j
@RequiredArgsConstructor
public class SparkClusterReconciler implements Reconciler<SparkCluster>, Cleaner<SparkCluster> {
  private final SparkClusterSubmissionWorker submissionWorker;
  private final SparkClusterStatusRecorder sparkClusterStatusRecorder;
  private final SentinelManager<SparkCluster> sentinelManager;

  /**
   * Reconciles the state of a SparkCluster resource.
   *
   * @param sparkCluster The SparkCluster resource to reconcile.
   * @param context The reconciliation context.
   * @return An UpdateControl object indicating the result of the reconciliation.
   * @throws Exception if an error occurs during reconciliation.
   */
  @Override
  public UpdateControl<SparkCluster> reconcile(
      SparkCluster sparkCluster, Context<SparkCluster> context) throws Exception {
    LoggingUtils.TrackedMDC trackedMDC = new LoggingUtils.TrackedMDC();
    try {
      trackedMDC.set(sparkCluster);
      if (sentinelManager.handleSentinelResourceReconciliation(sparkCluster, context.getClient())) {
        return UpdateControl.noUpdate();
      }
      log.debug("Start cluster reconciliation.");
      sparkClusterStatusRecorder.updateStatusFromCache(sparkCluster);
      SparkClusterContext ctx = new SparkClusterContext(sparkCluster, context, submissionWorker);
      List<ClusterReconcileStep> reconcileSteps = getReconcileSteps(sparkCluster);
      for (ClusterReconcileStep step : reconcileSteps) {
        ReconcileProgress progress = step.reconcile(ctx, sparkClusterStatusRecorder);
        if (progress.isCompleted()) {
          return ReconcilerUtils.toUpdateControl(sparkCluster, progress);
        }
      }
      return ReconcilerUtils.toUpdateControl(sparkCluster, completeAndDefaultRequeue());
    } finally {
      log.debug("Reconciliation completed.");
      trackedMDC.reset();
    }
  }

  /**
   * Updates the error status of a SparkCluster resource.
   *
   * @param sparkCluster The SparkCluster resource.
   * @param context The reconciliation context.
   * @param e The exception that occurred.
   * @return An ErrorStatusUpdateControl indicating no status update.
   */
  @Override
  public ErrorStatusUpdateControl<SparkCluster> updateErrorStatus(
      SparkCluster sparkCluster, Context<SparkCluster> context, Exception e) {
    LoggingUtils.TrackedMDC trackedMDC = new LoggingUtils.TrackedMDC();
    try {
      trackedMDC.set(sparkCluster);
      context
          .getRetryInfo()
          .ifPresent(
              retryInfo -> {
                if (log.isErrorEnabled()) {
                  log.error(
                      "Failed attempt: {}, last attempt: {}",
                      retryInfo.getAttemptCount(),
                      retryInfo.isLastAttempt());
                }
              });
      // JOSDK calls this on every retry attempt, and each one publishes. The event write is not
      // retried, so a write which a struggling API server dropped is recovered by a later attempt,
      // while ConfigurableEventRecorder drops a repeat with the same message within the minimum
      // interval, so a failure which persists only bumps the count of the one event.
      EventUtils.warn(
          context.eventRecorder(),
          EventUtils.REASON_RECONCILE_ERROR,
          "Spark Cluster Reconciliation failed. " + EventUtils.describe(e));
      return ErrorStatusUpdateControl.noStatusUpdate();
    } finally {
      trackedMDC.reset();
    }
  }

  /**
   * Prepares the event sources for the SparkCluster reconciler.
   *
   * @param context The EventSourceContext.
   * @return A List of EventSource objects.
   */
  @Override
  public List<EventSource<?, SparkCluster>> prepareEventSources(
      EventSourceContext<SparkCluster> context) {
    EventSource podEventSource =
        new InformerEventSource<>(
            InformerEventSourceConfiguration.from(Pod.class, SparkCluster.class)
                .withSecondaryToPrimaryMapper(
                    basicLabelSecondaryToPrimaryMapper(LABEL_SPARK_CLUSTER_NAME))
                .withLabelSelector(LABEL_SPARK_CLUSTER_NAME)
                .build(),
            context);
    List<EventSource<?, SparkCluster>> eventSources = new ArrayList<>();
    eventSources.add(podEventSource);
    if (KUEUE_ENABLED.getValue()) {
      eventSources.add(
          new InformerEventSource<>(
              // Mapped to its owner by the owner reference, the default, rather than by the name
              // label, since the Workload copies the labels of its owner, which may name another
              // resource.
              InformerEventSourceConfiguration.from(Workload.class, SparkCluster.class)
                  .withLabelSelector(LABEL_SPARK_CLUSTER_NAME)
                  // Only an admission change, including an eviction or a (de)activation, or a
                  // deletion needs a reconciliation. The operator creates the Workload itself,
                  // and the other updates would use up the rate limit before the driver or the
                  // master is observed.
                  .withOnAddFilter(workload -> false)
                  .withOnUpdateFilter(KueueWorkloadUtils::isAdmissionChanged)
                  .build(),
              context));
    }
    return eventSources;
  }

  /**
   * Returns a list of reconciliation steps based on the current state of the SparkCluster.
   *
   * @param cluster The SparkCluster resource.
   * @return A List of ClusterReconcileStep objects.
   */
  protected List<ClusterReconcileStep> getReconcileSteps(final SparkCluster cluster) {
    List<ClusterReconcileStep> steps = new ArrayList<>();
    steps.add(new ClusterValidateStep());
    steps.add(new ClusterTerminatedStep());
    switch (cluster.getStatus().getCurrentState().getCurrentStateSummary()) {
      case Submitted -> steps.add(new ClusterInitStep());
      // Spark Cluster is supposed to run infinitely, until it is suspended by spec.suspend.
      case RunningHealthy, Suspended -> steps.add(new ClusterSuspendStep());
      // A cluster which failed to request its resources releases them and terminates.
      case SchedulingFailure -> steps.add(new ClusterCleanUpStep());
      case Failed, ResourceReleased -> steps.add(new ClusterUnknownStateStep());
    }
    return steps;
  }

  /**
   * Performs cleanup operations for a SparkCluster resource when it is marked for deletion. This is
   * a Best-effort graceful termination upon delete.
   *
   * @param sparkCluster The SparkCluster resource that is marked for deletion.
   * @param context The context with which the operation is executed.
   * @return A DeleteControl object, with requeue if needed.
   */
  @Override
  public DeleteControl cleanup(SparkCluster sparkCluster, Context<SparkCluster> context) {
    LoggingUtils.TrackedMDC trackedMDC = new LoggingUtils.TrackedMDC();
    try {
      trackedMDC.set(sparkCluster);
      log.info("Cleaning up resources for SparkCluster.");
      SparkClusterContext ctx = new SparkClusterContext(sparkCluster, context, submissionWorker);
      List<ClusterReconcileStep> cleanupSteps = new ArrayList<>();
      cleanupSteps.add(new ClusterValidateStep());
      cleanupSteps.add(new ClusterTerminatedStep());
      for (ClusterReconcileStep step : cleanupSteps) {
        ReconcileProgress progress = step.reconcile(ctx, sparkClusterStatusRecorder);
        if (progress.isCompleted()) {
          if (progress.isRequeue()) {
            return DeleteControl.noFinalizerRemoval()
                .rescheduleAfter(progress.getRequeueAfterDuration());
          } else {
            break;
          }
        }
      }
    } catch (RuntimeException e) {
      EventUtils.warn(
          context.eventRecorder(),
          EventUtils.REASON_CLEANUP_ERROR,
          "Spark Cluster Cleanup failed, the resource cannot finish deleting. "
              + EventUtils.describe(e));
      throw e;
    } finally {
      log.info("Cleanup completed");
      trackedMDC.reset();
    }
    sparkClusterStatusRecorder.removeCachedStatus(sparkCluster);
    SecondaryResourceRetryTracker.clearFor(sparkCluster);
    return DeleteControl.defaultDelete();
  }
}
