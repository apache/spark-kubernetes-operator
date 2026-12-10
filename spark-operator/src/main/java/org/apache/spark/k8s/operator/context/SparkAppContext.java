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

package org.apache.spark.k8s.operator.context;

import static org.apache.spark.k8s.operator.Constants.LABEL_SPARK_APPLICATION_NAME;
import static org.apache.spark.k8s.operator.Constants.LABEL_SPARK_ROLE_DRIVER_VALUE;
import static org.apache.spark.k8s.operator.Constants.LABEL_SPARK_ROLE_EXECUTOR_VALUE;
import static org.apache.spark.k8s.operator.utils.Utils.driverLabels;
import static org.apache.spark.k8s.operator.utils.Utils.executorLabels;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.javaoperatorsdk.operator.api.reconciler.Context;

import org.apache.spark.k8s.operator.SparkAppResourceSpec;
import org.apache.spark.k8s.operator.SparkAppSubmissionWorker;
import org.apache.spark.k8s.operator.SparkApplication;
import org.apache.spark.k8s.operator.reconciler.SparkAppResourceSpecFactory;
import org.apache.spark.k8s.operator.utils.ReconcilerUtils;

/**
 * Context for {@link org.apache.spark.k8s.operator.SparkApplication} resource, including secondary
 * resource(s) and desired secondary resource spec
 */
public class SparkAppContext extends BaseContext<SparkApplication> {
  private final SparkApplication sparkApplication;
  private final SparkAppSubmissionWorker submissionWorker;

  /** secondaryResourceSpec is initialized in a lazy fashion - built upon the first attempt */
  private SparkAppResourceSpec secondaryResourceSpec;

  /** driverPodFromApi is initialized in a lazy fashion - built upon the first attempt */
  private Optional<Pod> driverPodFromApi;

  /**
   * Constructs a context for the given SparkApplication.
   *
   * @param sparkApplication The SparkApplication being reconciled.
   * @param josdkContext The JOSDK context of the current reconciliation.
   * @param submissionWorker The worker that builds the secondary resource spec.
   */
  public SparkAppContext(
      SparkApplication sparkApplication,
      Context<?> josdkContext,
      SparkAppSubmissionWorker submissionWorker) {
    super(josdkContext);
    this.sparkApplication = sparkApplication;
    this.submissionWorker = submissionWorker;
  }

  /**
   * Returns the driver pod for the Spark application, if present.
   *
   * @return An Optional containing the driver Pod, or empty if not found.
   */
  public Optional<Pod> getDriverPod() {
    return josdkContext
        .getSecondaryResourcesAsStream(Pod.class)
        .filter(
            p ->
                p.getMetadata()
                    .getLabels()
                    .entrySet()
                    .containsAll(driverLabels(sparkApplication).entrySet()))
        .findAny();
  }

  /**
   * Returns the driver pod of the current attempt, if present. A pod counts as the current
   * attempt's driver only if it carries the driver labels, has the name of the desired driver pod
   * spec and is not being deleted. The last condition tells a previous attempt's pod apart when
   * the driver pod name is reused across attempts (e.g. user-specified spark.app.id): the previous
   * attempt's pod has been deleted by the clean-up step before the application was scheduled to
   * restart, so it is either gone or terminating.
   *
   * <p>The informer cache is only used to find a candidate. Since the cache may still hold the
   * pre-deletion snapshot of a previous attempt's pod, the candidate is verified against the API
   * server and returned only if it is still a live driver pod there, see {@link #isLiveDriverPod}.
   * A failed verification is reported rather than read as an absent pod, since a caller concludes
   * from the answer that no driver has been requested and acts on that.
   *
   * @return An Optional containing the driver Pod of the current attempt, or empty if not found.
   * @throws KubernetesClientException if the candidate cannot be verified against the API server.
   */
  public Optional<Pod> getCurrentAttemptDriverPod() {
    List<Pod> driverPods =
        josdkContext
            .getSecondaryResourcesAsStream(Pod.class)
            .filter(p -> isLiveDriverPod(sparkApplication, p))
            .toList();
    if (driverPods.isEmpty()) {
      return Optional.empty();
    }
    String driverPodName = getDriverPodSpec().getMetadata().getName();
    if (driverPods.stream().noneMatch(p -> driverPodName.equals(p.getMetadata().getName()))) {
      return Optional.empty();
    }
    Pod livePod =
        josdkContext
            .getClient()
            .pods()
            .inNamespace(sparkApplication.getMetadata().getNamespace())
            .withName(driverPodName)
            .get();
    if (livePod == null || !isLiveDriverPod(sparkApplication, livePod)) {
      return Optional.empty();
    }
    return Optional.of(livePod);
  }

  /**
   * Checks whether the given pod is a live driver pod of the given application, i.e. it carries
   * the driver labels of the application and is not being deleted. A pod in the informer cache and
   * one on the API server are checked alike, so that both agree on what the driver is.
   *
   * @param app The SparkApplication.
   * @param pod The pod to check.
   * @return True if the pod is a driver pod of the application which is not being deleted.
   */
  public static boolean isLiveDriverPod(SparkApplication app, Pod pod) {
    return pod.getMetadata().getDeletionTimestamp() == null
        && pod.getMetadata().getLabels().entrySet().containsAll(driverLabels(app).entrySet());
  }

  /**
   * Live lookup of the driver pod against the API server, bypassing the informer cache. The result
   * is memoized for the lifetime of this context so that multiple observe steps share a single
   * API call.
   * @return An Optional containing the driver Pod as known to the API server.
   */
  public Optional<Pod> getDriverPodFromApi() {
    synchronized (this) {
      if (driverPodFromApi == null) {
        driverPodFromApi =
            josdkContext
                .getClient()
                .pods()
                .inNamespace(sparkApplication.getMetadata().getNamespace())
                .withLabels(driverLabels(sparkApplication))
                .list()
                .getItems()
                .stream()
                .findAny();
      }
      return driverPodFromApi;
    }
  }

  /**
   * Returns the driver pods of the Spark application in the informer cache, of any attempt, see
   * {@link org.apache.spark.k8s.operator.utils.ExecutorStateUtils.CurrentAttempt}.
   *
   * @return A Set of Pods with the driver labels of the application.
   */
  public Set<Pod> getDriverPodsForApplication() {
    return josdkContext
        .getSecondaryResourcesAsStream(Pod.class)
        .filter(
            p ->
                p.getMetadata()
                    .getLabels()
                    .entrySet()
                    .containsAll(driverLabels(sparkApplication).entrySet()))
        .collect(Collectors.toSet());
  }

  /**
   * Returns a set of executor pods for the Spark application.
   *
   * @return A Set of Pods representing the executors.
   */
  public Set<Pod> getExecutorsForApplication() {
    return josdkContext
        .getSecondaryResourcesAsStream(Pod.class)
        .filter(
            p ->
                p.getMetadata()
                    .getLabels()
                    .entrySet()
                    .containsAll(executorLabels(sparkApplication).entrySet()))
        .collect(Collectors.toSet());
  }

  /**
   * Checks whether any driver or executor pod of the application remains, including one which is
   * being deleted. A pod in the informer cache answers it without a request. An empty cache is
   * verified against the API server, which does not miss an executor that was created just before
   * the driver was deleted. Other pods which carry the application label do not count.
   *
   * @return True if a driver or executor pod of the application remains.
   * @throws KubernetesClientException if the pods cannot be listed.
   */
  public boolean hasDriverOrExecutorPods() {
    if (getDriverPod().isPresent() || !getExecutorsForApplication().isEmpty()) {
      return true;
    }
    return ReconcilerUtils.hasPods(
        josdkContext.getClient(),
        sparkApplication.getMetadata().getNamespace(),
        LABEL_SPARK_APPLICATION_NAME,
        sparkApplication.getMetadata().getName(),
        LABEL_SPARK_ROLE_DRIVER_VALUE,
        LABEL_SPARK_ROLE_EXECUTOR_VALUE);
  }

  private SparkAppResourceSpec getSecondaryResourceSpec() {
    synchronized (this) {
      if (secondaryResourceSpec == null) {
        secondaryResourceSpec =
            SparkAppResourceSpecFactory.buildResourceSpec(
                sparkApplication, josdkContext.getClient(), submissionWorker, kueuePodSetInfos);
      }
      return secondaryResourceSpec;
    }
  }

  /**
   * Drops the resource spec built before the KueuePodSetInfo, since it reaches the driver and the
   * executors through the pod templates which the submission builds the resources from.
   */
  @Override
  protected void applyKueuePodSetInfos() {
    // The caller holds this lock already, which is re-entrant, so that the field is guarded by
    // the same monitor as every other access to it.
    synchronized (this) {
      secondaryResourceSpec = null;
    }
  }

  /**
   * Returns the SparkApplication resource associated with this context.
   *
   * @return The SparkApplication resource.
   */
  @Override
  public SparkApplication getResource() {
    return sparkApplication;
  }

  /**
   * Returns a list of pre-driver resources specifications.
   *
   * @return A List of HasMetadata objects representing pre-driver resources.
   */
  public List<HasMetadata> getDriverPreResourcesSpec() {
    return getSecondaryResourceSpec().getDriverPreResources();
  }

  /**
   * Returns the driver pod specification.
   *
   * @return The Pod object representing the driver pod specification.
   */
  public Pod getDriverPodSpec() {
    return getSecondaryResourceSpec().getConfiguredPod();
  }

  /**
   * Returns a list of driver resources specifications.
   *
   * @return A List of HasMetadata objects representing driver resources.
   */
  public List<HasMetadata> getDriverResourcesSpec() {
    return getSecondaryResourceSpec().getDriverResources();
  }
}
