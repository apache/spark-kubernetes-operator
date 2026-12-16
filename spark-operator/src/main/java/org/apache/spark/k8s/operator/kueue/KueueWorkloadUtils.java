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

package org.apache.spark.k8s.operator.kueue;

import static java.net.HttpURLConnection.HTTP_CONFLICT;
import static java.net.HttpURLConnection.HTTP_FORBIDDEN;
import static java.net.HttpURLConnection.HTTP_NOT_FOUND;
import static org.apache.spark.k8s.operator.config.SparkOperatorConf.KUEUE_ENABLED;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BooleanSupplier;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.SerializationFeature;
import io.fabric8.kubernetes.api.model.Condition;
import io.fabric8.kubernetes.api.model.ConditionBuilder;
import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.api.model.PodSpec;
import io.fabric8.kubernetes.api.model.PodTemplateSpec;
import io.fabric8.kubernetes.api.model.Toleration;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import lombok.extern.slf4j.Slf4j;

import org.apache.spark.k8s.operator.BaseResource;
import org.apache.spark.k8s.operator.Constants;
import org.apache.spark.k8s.operator.client.KubernetesClientFactory;
import org.apache.spark.k8s.operator.context.BaseContext;
import org.apache.spark.k8s.operator.kueue.v1beta2.AdmissionCheckState;
import org.apache.spark.k8s.operator.kueue.v1beta2.PodSet;
import org.apache.spark.k8s.operator.kueue.v1beta2.PodSetAssignment;
import org.apache.spark.k8s.operator.kueue.v1beta2.PodSetUpdate;
import org.apache.spark.k8s.operator.kueue.v1beta2.PriorityClassRef;
import org.apache.spark.k8s.operator.kueue.v1beta2.ResourceFlavor;
import org.apache.spark.k8s.operator.kueue.v1beta2.Workload;
import org.apache.spark.k8s.operator.kueue.v1beta2.WorkloadSpec;
import org.apache.spark.k8s.operator.kueue.v1beta2.WorkloadStatus;
import org.apache.spark.k8s.operator.reconciler.ReconcileProgress;
import org.apache.spark.k8s.operator.utils.EventUtils;
import org.apache.spark.k8s.operator.utils.ModelUtils;
import org.apache.spark.k8s.operator.utils.ReconcilerUtils;
import org.apache.spark.k8s.operator.utils.SecondaryResourceBackoffException;
import org.apache.spark.k8s.operator.utils.SecondaryResourceRetryTracker;

/** Utilities to create, check and release Kueue Workloads. */
@Slf4j
public final class KueueWorkloadUtils {

  /** Annotation holding the hash of the pod sets which the Workload was created with. */
  public static final String ANNOTATION_POD_SETS_HASH = "spark.operator/kueue-pod-sets-hash";

  /**
   * Type of the Kueue condition which releases the quota of a terminated resource. It has to match
   * the type which {@link WorkloadStatus#isFinished} checks, since that guards the recording.
   */
  private static final String CONDITION_FINISHED = "Finished";

  /** Type of the Kueue condition which marks an evicted Workload. */
  private static final String CONDITION_EVICTED = "Evicted";

  /**
   * Type of the Kueue condition which reports that the pods of a Workload are ready. It has to
   * match the type which {@link WorkloadStatus#isPodsReady} checks, since that guards the
   * recording.
   */
  private static final String CONDITION_PODS_READY = "PodsReady";

  /**
   * Requeue interval after {@link AdmissionResult#STALE} and after a transient API failure. It is
   * short because both go away shortly, while an unchanged admission and a persistent failure are
   * retried with the default interval.
   */
  public static final Duration STALE_WORKLOAD_REQUEUE_INTERVAL = Duration.ofSeconds(5);

  private KueueWorkloadUtils() {}

  /** Outcome of {@link #requestAdmission(KubernetesClient, Workload)}. */
  public enum AdmissionResult {
    /** Kueue admitted the Workload, so the requested resources can be created. */
    ADMITTED,
    /** The Workload waits for quota, so the resource creation is held. */
    PENDING,
    /**
     * The existing Workload cannot be used because it is owned by another resource, requests
     * outdated pod sets, is evicted, or is being deleted. It is deleted so that a later
     * reconciliation creates the Workload of the current spec.
     */
    STALE,
    /**
     * The existing Workload is evicted, but the requeue backoff which Kueue records on it has not
     * elapsed yet. It is kept until then, since its deletion would drop the backoff.
     */
    BACKOFF
  }

  /**
   * Response of {@link #requestAdmission(KubernetesClient, Workload)}.
   *
   * @param result The AdmissionResult for the Workload.
   * @param workload The existing or created Workload, which carries the admission if {@link
   *     AdmissionResult#ADMITTED}.
   */
  public record AdmissionResponse(AdmissionResult result, Workload workload) {}

  /**
   * Creates the given Workload if it does not exist yet and reports whether Kueue admitted it.
   *
   * @param client The KubernetesClient.
   * @param desired The Workload built for the resource to be admitted. The priority and the pod
   *     sets hash annotation are added to it in place.
   * @return The AdmissionResponse for the Workload.
   * @throws IllegalStateException if the Workload can neither be read nor created, or if its
   *     priority class does not exist.
   * @throws KubernetesClientException if the Workload cannot be created, or a stale Workload cannot
   *     be deleted. Unlike {@link #releaseWorkload}, this is not swallowed so that the resource is
   *     not created until the stale Workload is gone.
   * @throws SecondaryResourceBackoffException if retrying the Workload creation requires a longer
   *     wait than the reconciler should block its thread for, or if a previously parked retry is
   *     not due yet.
   */
  public static AdmissionResponse requestAdmission(
      final KubernetesClient client, final Workload desired) {
    return requestAdmission(client, desired, null);
  }

  static AdmissionResponse requestAdmission(
      final KubernetesClient client,
      final Workload desired,
      final BaseResource<?, ?, ?, ?, ?> owner) {
    KueueWorkloadPriority.setPriority(client, desired);
    String podSetsHash = hashPodSets(desired);
    Map<String, String> desiredAnnotations = new HashMap<>();
    if (desired.getMetadata().getAnnotations() != null) {
      desiredAnnotations.putAll(desired.getMetadata().getAnnotations());
    }
    desiredAnnotations.put(ANNOTATION_POD_SETS_HASH, podSetsHash);
    desired.getMetadata().setAnnotations(desiredAnnotations);
    Optional<Workload> current =
        ReconcilerUtils.getOrCreateSecondaryResource(client, desired, owner);
    if (current.isEmpty()) {
      throw new IllegalStateException(
          "Failed to request Kueue Workload with name: " + desired.getMetadata().getName());
    }
    Workload workload = current.get();
    if (workload.getMetadata().getDeletionTimestamp() != null) {
      log.debug(
          "Waiting for the Kueue Workload {} to be deleted.", workload.getMetadata().getName());
      return new AdmissionResponse(AdmissionResult.STALE, workload);
    }
    if (!Objects.equals(controllerUid(workload), controllerUid(desired))) {
      // A Workload of a deleted resource that had the same name is not garbage collected yet.
      log.info(
          "Deleting the Kueue Workload {} which is owned by another resource.",
          workload.getMetadata().getName());
      deleteWorkload(client, workload);
      return new AdmissionResponse(AdmissionResult.STALE, workload);
    }
    if (isDeactivated(workload)) {
      // Kueue neither counts nor admits a deactivated Workload, so the resources wait until it is
      // reactivated rather than start outside the quota. It is kept as it is, since a new Workload
      // of the same name would come back active.
      return new AdmissionResponse(AdmissionResult.PENDING, workload);
    }
    WorkloadStatus status = workload.getStatus();
    boolean holdsQuota = status != null && (status.isQuotaReserved() || status.isAdmitted());
    // Kueue also marks a Workload which is deactivated while pending as evicted, and keeps the
    // condition after it is reactivated until the quota is reserved again. Such a Workload holds no
    // quota and is queued again by Kueue itself, so it is kept.
    if (holdsQuota && findEviction(workload).isPresent()) {
      if (!remainingRequeueBackoff(workload).isZero()) {
        return new AdmissionResponse(AdmissionResult.BACKOFF, workload);
      }
      // Kueue keeps the Admitted condition of an evicted Workload, whose quota is about to be taken
      // by another workload. Nothing was requested for it here, so the quota is released and the
      // resource is queued again with a new Workload.
      log.info(
          "Deleting the Kueue Workload {} which is evicted.", workload.getMetadata().getName());
      deleteWorkload(client, workload);
      return new AdmissionResponse(AdmissionResult.STALE, workload);
    }
    if (isAdmitted(workload)) {
      return new AdmissionResponse(AdmissionResult.ADMITTED, workload);
    }
    Map<String, String> annotations = workload.getMetadata().getAnnotations();
    if (annotations == null || !podSetsHash.equals(annotations.get(ANNOTATION_POD_SETS_HASH))) {
      // The spec changed while waiting, so the queued request no longer matches the resources.
      log.info(
          "Deleting the pending Kueue Workload {} whose pod sets are outdated.",
          workload.getMetadata().getName());
      deleteWorkload(client, workload);
      return new AdmissionResponse(AdmissionResult.STALE, workload);
    }
    WorkloadSpec spec = workload.getSpec();
    boolean changed = false;
    String desiredQueueName = desired.getSpec().getQueueName();
    boolean quotaReserved = workload.getStatus() != null && workload.getStatus().isQuotaReserved();
    if (!quotaReserved && !Objects.equals(spec.getQueueName(), desiredQueueName)) {
      // Like Kueue, a queue label changed before the quota is reserved moves the Workload to the
      // new queue in place. After that, the Workload CEL rules freeze its queue name.
      log.info(
          "Moving the pending Kueue Workload {} to queue {}.",
          workload.getMetadata().getName(),
          desiredQueueName);
      spec.setQueueName(desiredQueueName);
      Map<String, String> labels = new HashMap<>(workload.getMetadata().getLabels());
      labels.put(Constants.LABEL_QUEUE_NAME, desiredQueueName);
      workload.getMetadata().setLabels(labels);
      changed = true;
    }
    PriorityClassRef desiredPriorityClassRef = desired.getSpec().getPriorityClassRef();
    if (desired.getSpec().getPriority() != null
        && !Objects.equals(spec.getPriorityClassRef(), desiredPriorityClassRef)
        && KueueWorkloadPriority.isPriorityClassChangeAllowed(
            workload, desiredPriorityClassRef)) {
      // Like Kueue, a changed priority class is applied in place so that the Workload keeps its
      // position in the queue.
      log.info(
          "Updating the priority class of the pending Kueue Workload {}.",
          workload.getMetadata().getName());
      spec.setPriorityClassRef(desiredPriorityClassRef);
      spec.setPriority(desired.getSpec().getPriority());
      changed = true;
    }
    if (updatePodsReadyExecutors(workload, desired)) {
      changed = true;
    }
    if (changed) {
      client.resource(workload).update();
    }
    return new AdmissionResponse(AdmissionResult.PENDING, workload);
  }

  /**
   * Copies the annotation of the desired Workload which holds how many executors must be ready to
   * the pending Workload if it differs. Kueue does not read it, so it is updated in place, and the
   * Workload keeps its position in the queue.
   *
   * @param pending The pending Workload, which is modified in place.
   * @param desired The Workload built for the resource.
   * @return True if the pending Workload was modified.
   */
  private static boolean updatePodsReadyExecutors(final Workload pending, final Workload desired) {
    String podsReadyExecutors = getPodsReadyExecutors(desired);
    if (Objects.equals(podsReadyExecutors, getPodsReadyExecutors(pending))) {
      return false;
    }
    log.info(
        "Updating the ready executors which the pending Kueue Workload {} requires.",
        pending.getMetadata().getName());
    Map<String, String> annotations = new HashMap<>(pending.getMetadata().getAnnotations());
    if (podsReadyExecutors == null) {
      annotations.remove(KueueWorkloadFactory.ANNOTATION_PODS_READY_EXECUTORS);
    } else {
      annotations.put(KueueWorkloadFactory.ANNOTATION_PODS_READY_EXECUTORS, podsReadyExecutors);
    }
    pending.getMetadata().setAnnotations(annotations);
    return true;
  }

  private static String getPodsReadyExecutors(final Workload workload) {
    Map<String, String> annotations = workload.getMetadata().getAnnotations();
    return annotations == null
        ? null
        : annotations.get(KueueWorkloadFactory.ANNOTATION_PODS_READY_EXECUTORS);
  }

  /**
   * Requests the Kueue admission of the resource of the given context and reports the progress to
   * return until it is granted. The pending event is published on every reconcile while the
   * Workload waits, including while it is deactivated or in the requeue backoff after an eviction,
   * since it is the only signal a queued first attempt has. A stale Workload is
   * replaced by the operator itself shortly, so it publishes nothing until the new Workload is
   * queued. An API failure of the request is retried rather than failing the resource: a transient
   * one shortly, a persistent one with the default interval, so that its event is not rewritten
   * every few seconds until a user fixes the cause. Once admitted, the flavors which Kueue
   * assigned, with the pod set updates of the admission checks, are set to the context, so that
   * the secondary resources are built with them.
   *
   * @param context The context of the resource to be admitted.
   * @param desired The Workload built for the resource. The pod sets hash annotation is added to it
   *     in place.
   * @param requested The resources held until the admission, as named in the events and logs, e.g.
   *     {@code "driver"}.
   * @return The progress to return while the admission is not granted, or empty to proceed.
   */
  public static Optional<ReconcileProgress> holdForAdmission(
      final BaseContext<?> context, final Workload desired, final String requested) {
    Optional<Duration> remainingBackoff =
        SecondaryResourceRetryTracker.remainingBackoffFor(context.getResource());
    if (remainingBackoff.isPresent()) {
      log.debug(
          "Parked Kueue Workload creation retry is not due yet, requeueing in {}.",
          remainingBackoff.get());
      return Optional.of(ReconcileProgress.completeAndRequeueAfter(remainingBackoff.get()));
    }
    AdmissionResponse admission;
    try {
      admission = requestAdmission(context.getClient(), desired, context.getResource());
    } catch (SecondaryResourceBackoffException e) {
      log.info(
          "Parking retry of Kueue Workload creation instead of blocking the reconciler thread. {}",
          e.getMessage());
      return Optional.of(ReconcileProgress.completeAndRequeueAfter(e.getRequeueAfter()));
    } catch (KubernetesClientException e) {
      return Optional.of(retryAfterRequestFailure(context, e, "Failed to request Kueue admission"));
    } catch (IllegalStateException e) {
      log.warn("Failed to request Kueue admission, will retry.", e);
      // A malformed Workload is never transient, so it is reported like the persistent API failure.
      EventUtils.warn(
          context.getEventRecorder(),
          EventUtils.REASON_KUEUE_ADMISSION_REQUEST_FAILED,
          "Failed to request Kueue admission, will retry. " + EventUtils.describe(e));
      return Optional.of(ReconcileProgress.completeAndDefaultRequeue());
    }
    if (admission.result() == AdmissionResult.STALE) {
      return Optional.of(
          ReconcileProgress.completeAndRequeueAfter(STALE_WORKLOAD_REQUEUE_INTERVAL));
    }
    String workloadName = desired.getMetadata().getName();
    if (admission.result() == AdmissionResult.BACKOFF) {
      Workload evicted = admission.workload();
      // Like the pending event below, it is the only signal of the wait.
      EventUtils.normal(
          context.getEventRecorder(),
          EventUtils.REASON_KUEUE_ADMISSION_PENDING,
          "Kueue evicted Workload "
              + workloadName
              + " ("
              + findEviction(evicted).map(Condition::getMessage).orElse("")
              + "), it is queued again after "
              + evicted.getStatus().getRequeueState().getRequeueAt()
              + ", "
              + requested
              + " would be requested after the admission.");
      log.debug("The Kueue Workload {} is evicted, waiting for its requeue backoff.", workloadName);
      Duration backoff = remainingRequeueBackoff(evicted);
      ReconcileProgress defaultRequeue = ReconcileProgress.completeAndDefaultRequeue();
      // A long backoff is waited out in default intervals, so that the event is republished like
      // the pending event.
      return Optional.of(
          backoff.compareTo(defaultRequeue.getRequeueAfterDuration()) < 0
              ? ReconcileProgress.completeAndRequeueAfter(backoff)
              : defaultRequeue);
    }
    if (admission.result() == AdmissionResult.PENDING) {
      // Republished while the Workload waits, rather than once when it is created. The event sink
      // keys the Event on the reason, so a repeat bumps the count of the one Event instead of
      // creating another, and it restores an Event that the API server has already dropped after
      // its retention: a queued first attempt has no persisted status to fall back on.
      EventUtils.normal(
          context.getEventRecorder(),
          EventUtils.REASON_KUEUE_ADMISSION_PENDING,
          isDeactivated(admission.workload())
              ? "Kueue Workload "
                  + workloadName
                  + " is deactivated, "
                  + requested
                  + " would be requested after it is reactivated and admitted."
              : "Waiting for Kueue to admit Workload "
                  + workloadName
                  + " in queue "
                  + desired.getSpec().getQueueName()
                  + ", "
                  + requested
                  + " would be requested after the admission.");
      log.debug(
          "Kueue has not admitted the Workload {}, {} would not be requested.",
          workloadName,
          requested);
      return Optional.of(ReconcileProgress.completeAndDefaultRequeue());
    }
    Map<String, KueuePodSetInfo> podSetInfos;
    try {
      podSetInfos = resolvePodSetInfos(context.getClient(), admission.workload());
      checkNoPodTemplateConflict(podSetInfos, desired);
    } catch (KubernetesClientException e) {
      return Optional.of(retryAfterFlavorReadFailure(context, e, workloadName));
    } catch (IllegalArgumentException e) {
      // Like Kueue, a conflict is permanent, so the quota is released before the caller fails the
      // resource, which this step does not reach again. The release itself is retried, since a
      // Workload left behind holds the quota of a resource that never starts.
      Optional<ReconcileProgress> retry =
          releaseOrRetry(context, "Failed to release the Kueue Workload of a rejected admission");
      if (retry.isPresent()) {
        return retry;
      }
      throw e;
    }
    EventUtils.normal(
        context.getEventRecorder(),
        EventUtils.REASON_KUEUE_ADMITTED,
        "Kueue admitted Workload " + workloadName + ", requesting " + requested + ".");
    context.setKueuePodSetInfos(podSetInfos);
    return Optional.empty();
  }

  /**
   * Sets the KueuePodSetInfo of the Workload which Kueue admitted before on the context of a
   * resource whose driver or master exists already. Such a reconcile applies the secondary
   * resources again without requesting the admission, so rebuilding them without it would remove
   * the node selector, the tolerations, the labels and the annotations which Kueue assigned to the
   * pods.
   *
   * @param context The context of the resource to be reconciled.
   * @return The progress to return while the flavors cannot be read, or empty to proceed.
   * @throws IllegalArgumentException if the KueuePodSetInfo conflicts with a pod set, like {@link
   *     #holdForAdmission}.
   */
  public static Optional<ReconcileProgress> applyAdmittedPodSetInfos(final BaseContext<?> context) {
    HasMetadata resource = context.getResource();
    String workloadName = KueueWorkloadFactory.getWorkloadName(resource);
    Workload workload;
    try {
      workload =
          context
              .getClient()
              .resources(Workload.class)
              .inNamespace(resource.getMetadata().getNamespace())
              .withName(workloadName)
              .get();
    } catch (KubernetesClientException e) {
      return Optional.of(retryAfterRequestFailure(context, e, "Failed to read the Kueue Workload"));
    }
    if (workload == null || !isAdmitted(workload)) {
      // A Workload which is gone or not admitted must not hold the resources which are already
      // running. Kueue keeps the admission of an evicted one until they are released.
      log.debug("The Kueue Workload {} is not admitted, applying no flavors.", workloadName);
      return Optional.empty();
    }
    try {
      Map<String, KueuePodSetInfo> podSetInfos = resolvePodSetInfos(context.getClient(), workload);
      // The pod set templates of the Workload hold the node selectors as of the admission, so the
      // check reports a ResourceFlavor which was edited since. Unlike the admission, the quota is
      // not released with the failure: the pods it was reserved for are running already.
      checkNoPodTemplateConflict(podSetInfos, workload);
      context.setKueuePodSetInfos(podSetInfos);
    } catch (KubernetesClientException e) {
      return Optional.of(retryAfterFlavorReadFailure(context, e, workloadName));
    }
    return Optional.empty();
  }

  /**
   * Reports a failed read of the ResourceFlavors and returns the progress to retry it with. Like
   * the admission request, a transport level failure goes away on its own, while a persistent one
   * is retried with the default interval. Only a rejected read is reported as the missing
   * ClusterRole for the cluster-scoped ResourceFlavors, since a flavor which an admitted Workload
   * references is also missing when it was deleted or renamed.
   */
  private static ReconcileProgress retryAfterFlavorReadFailure(
      final BaseContext<?> context, final KubernetesClientException e, final String workloadName) {
    log.warn("Failed to read the Kueue ResourceFlavors of Workload {}.", workloadName, e);
    if (ReconcilerUtils.isTransientError(e)) {
      return ReconcileProgress.completeAndRequeueAfter(STALE_WORKLOAD_REQUEUE_INTERVAL);
    }
    String cause =
        e.getCode() == HTTP_FORBIDDEN
            ? "The operator needs the ClusterRole to read the cluster-scoped ResourceFlavors. "
            : "";
    EventUtils.warn(
        context.getEventRecorder(),
        EventUtils.REASON_KUEUE_RESOURCE_FLAVOR_READ_FAILED,
        "Failed to read the Kueue ResourceFlavors, will retry. " + cause + EventUtils.describe(e));
    return ReconcileProgress.completeAndDefaultRequeue();
  }

  /**
   * Reports a failed Kueue admission request, or a failed read that has to happen before one, and
   * returns the progress to retry it with. Like a status update failure, a transport level
   * failure is not published, since writing an event would only add load to an API server that is
   * often the cause of it, and it goes away on its own, so it keeps the short interval. Anything
   * else, such as a missing Kueue or the RBAC rules for it, is retried with the default interval,
   * so that its event is not rewritten every few seconds until a user fixes the cause.
   *
   * @param context The context of the resource whose admission is held.
   * @param e The failure to report.
   * @param what What failed, as named in the event and the log, e.g. {@code "Failed to request
   *     Kueue admission"}.
   * @return The progress to return while the admission is not granted.
   */
  public static ReconcileProgress retryAfterRequestFailure(
      final BaseContext<?> context, final KubernetesClientException e, final String what) {
    log.warn("{}, will retry.", what, e);
    if (ReconcilerUtils.isTransientError(e)) {
      return ReconcileProgress.completeAndRequeueAfter(STALE_WORKLOAD_REQUEUE_INTERVAL);
    }
    EventUtils.warn(
        context.getEventRecorder(),
        EventUtils.REASON_KUEUE_ADMISSION_REQUEST_FAILED,
        what + ", will retry. " + EventUtils.describe(e));
    return ReconcileProgress.completeAndDefaultRequeue();
  }

  /**
   * Handles the Workload of a resource whose queue label was removed. A pending Workload is
   * released, since the resource now starts without Kueue, so Kueue would otherwise admit it later
   * into quota which nothing uses. An admitted Workload is kept, since the resources it was
   * admitted for may be running already, and it is released with them like the Workload of a
   * queued resource. If they were requested already, its flavors are applied again like {@link
   * #applyAdmittedPodSetInfos}, since the secondary resources are applied again in this reconcile.
   * Otherwise they start without Kueue, so the flavors are not read, which must not hold them
   * back, and an evicted or deactivated Workload is released first rather than kept for resources
   * whose quota Kueue is about to take or no longer counts. Like the admission request, a failed
   * release is retried
   * before the resources are requested.
   *
   * @param context The context of the resource without a queue name label.
   * @param requested Whether the driver or master was requested already. It is checked only for
   *     an admitted Workload, so that a resource without one costs no lookup.
   * @return The progress to return while the release or the read of the flavors fails, or empty to
   *     proceed.
   * @throws IllegalArgumentException if the flavors of an admitted Workload conflict with a pod set
   *     of the requested resources, like {@link #applyAdmittedPodSetInfos}.
   */
  public static Optional<ReconcileProgress> handleDequeuedWorkload(
      final BaseContext<?> context, final BooleanSupplier requested) {
    Optional<Workload> workload = context.getCachedKueueWorkload();
    if (workload.isEmpty()) {
      return Optional.empty();
    }
    if (isAdmitted(workload.get())) {
      if (requested.getAsBoolean()) {
        return applyAdmittedPodSetInfos(context);
      }
      if (findEviction(workload.get()).isEmpty() && !isDeactivated(workload.get())) {
        return Optional.empty();
      }
    }
    log.info(
        "Deleting the unused Kueue Workload {} whose owner was removed from the queue.",
        workload.get().getMetadata().getName());
    return releaseOrRetry(
        context, "Failed to release the Kueue Workload of a resource removed from its queue");
  }

  /**
   * Deletes the Workload of the resource of the given context before its resources are requested
   * or it fails, and reports the progress to retry a failed deletion with, like a failed admission
   * request.
   *
   * @param context The context of the resource owning the Workload.
   * @param what What failed, as named in the event and the log.
   * @return The progress to return while the deletion fails, or empty once it succeeded.
   */
  private static Optional<ReconcileProgress> releaseOrRetry(
      final BaseContext<?> context, final String what) {
    try {
      deleteWorkloadOf(context.getClient(), context.getResource());
    } catch (KubernetesClientException e) {
      return Optional.of(retryAfterRequestFailure(context, e, what));
    }
    return Optional.empty();
  }

  /**
   * Reports that the Kueue queue name label of the resource of the given context is ignored, since
   * the Kueue integration is disabled. The label is set by the author of the resource, who may not
   * see the operator configuration, so the event is the only signal that it is not queued.
   *
   * @param context The context of the resource labeled with a queue name.
   */
  public static void warnQueueNameIgnored(final BaseContext<?> context) {
    HasMetadata resource = context.getResource();
    log.debug("Kueue integration is disabled, {} is not queued.", resource.getKind());
    EventUtils.warn(
        context.getEventRecorder(),
        EventUtils.REASON_KUEUE_DISABLED,
        "The "
            + Constants.LABEL_QUEUE_NAME
            + " label is ignored because the Kueue integration is disabled, so the "
            + resource.getKind()
            + " is not queued. Set "
            + KUEUE_ENABLED.getKey()
            + " to true to enable it.");
  }

  /**
   * Resolves the node selector and tolerations of the ResourceFlavors which Kueue assigned to each
   * pod set of the admitted Workload, like Kueue's `podset.FromAssignment`, and merges the
   * podSetUpdates of its admission checks into them, like Kueue's `podset.FromUpdate`. The Topology
   * Aware Scheduling gate and annotation are not handled. The flavors of a pod set are applied in
   * the order of the resource names, so that a later flavor overwrites a node label
   * deterministically. Like Kueue built-in integrations, each admission check adds its first
   * podSetUpdate of the pod set, in the order of `status.admissionChecks`, which Kueue keeps sorted
   * by name. Their state is not checked, since Kueue admits a Workload only once all of its
   * admission checks are ready.
   *
   * @param client The KubernetesClient.
   * @param admitted The admitted Workload.
   * @return The KueuePodSetInfo by the pod set name. A pod set without an assignment, or one to
   *     which neither its flavors nor the podSetUpdates add anything, is absent, so that the
   *     resources of such a pod set are built as they are without Kueue.
   * @throws KubernetesClientException if a ResourceFlavor cannot be read.
   * @throws IllegalArgumentException if a podSetUpdate changes a value of the node selector, the
   *     labels or the annotations which the flavors or an earlier admission check assigned to the
   *     pod set. Like Kueue built-in integrations, this is permanent. A conflict with the pod
   *     templates is checked separately, like Kueue's `podset.Merge`.
   */
  public static Map<String, KueuePodSetInfo> resolvePodSetInfos(
      final KubernetesClient client, final Workload admitted) {
    Map<String, KueuePodSetInfo> result = new HashMap<>();
    WorkloadStatus status = admitted.getStatus();
    if (status == null || status.getAdmission() == null) {
      return result;
    }
    List<AdmissionCheckState> admissionChecks =
        status.getAdmissionChecks() == null ? List.of() : status.getAdmissionChecks();
    Map<String, ResourceFlavor> flavorCache = new HashMap<>();
    for (PodSetAssignment assignment : status.getAdmission().getPodSetAssignments()) {
      Map<String, String> nodeSelector = new HashMap<>();
      List<Toleration> tolerations = new ArrayList<>();
      if (assignment.getFlavors() != null) {
        // Like Kueue, a flavor assigned to several resources is applied once.
        Set<String> flavorNames =
            new LinkedHashSet<>(new TreeMap<>(assignment.getFlavors()).values());
        for (String flavorName : flavorNames) {
          ResourceFlavor flavor =
              flavorCache.computeIfAbsent(flavorName, name -> getResourceFlavor(client, name));
          if (flavor.getSpec().getNodeLabels() != null) {
            nodeSelector.putAll(flavor.getSpec().getNodeLabels());
          }
          if (flavor.getSpec().getTolerations() != null) {
            KueuePodSetInfo.addTolerations(tolerations, flavor.getSpec().getTolerations());
          }
        }
      }
      Map<String, String> labels = new HashMap<>();
      Map<String, String> annotations = new HashMap<>();
      String podSetName = assignment.getName();
      for (AdmissionCheckState check : admissionChecks) {
        Optional<PodSetUpdate> found = findPodSetUpdate(check, podSetName);
        if (found.isEmpty()) {
          continue;
        }
        PodSetUpdate update = found.get();
        String conflict =
            "Kueue admission check "
                + check.getName()
                + " conflicts with the ResourceFlavors or an earlier admission check of the "
                + podSetName
                + " pods for the ";
        putAllWithoutConflict(nodeSelector, update.getNodeSelector(), conflict + "node selector");
        putAllWithoutConflict(labels, update.getLabels(), conflict + "labels");
        putAllWithoutConflict(annotations, update.getAnnotations(), conflict + "annotations");
        if (update.getTolerations() != null) {
          KueuePodSetInfo.addTolerations(tolerations, update.getTolerations());
        }
      }
      if (nodeSelector.isEmpty()
          && tolerations.isEmpty()
          && labels.isEmpty()
          && annotations.isEmpty()) {
        continue;
      }
      result.put(
          podSetName, new KueuePodSetInfo(nodeSelector, tolerations, labels, annotations));
    }
    return result;
  }

  /** Like Kueue, only the first podSetUpdate of a pod set in an admission check is used. */
  private static Optional<PodSetUpdate> findPodSetUpdate(
      final AdmissionCheckState check, final String podSetName) {
    if (check.getPodSetUpdates() == null) {
      return Optional.empty();
    }
    return check.getPodSetUpdates().stream()
        .filter(update -> podSetName.equals(update.getName()))
        .findFirst();
  }

  /**
   * Like Kueue's `PodSetInfo.Merge`, adds the values of a podSetUpdate to the ones which the
   * flavors and the earlier admission checks assigned to a pod set, which it must not change.
   */
  private static void putAllWithoutConflict(
      final Map<String, String> assigned,
      final Map<String, String> updated,
      final String conflict) {
    checkNoConflict(conflict, assigned, updated);
    if (updated != null) {
      assigned.putAll(updated);
    }
  }

  /**
   * Like Kueue's `maps.HaveConflict`, a key which both maps have must have the same value.
   *
   * @param conflict The start of the message, which names what conflicts.
   * @param existing The values before the merge, reported as `value1`.
   * @param added The values to be merged, reported as `value2`.
   * @throws IllegalArgumentException if a key of both maps has different values.
   */
  private static void checkNoConflict(
      final String conflict, final Map<String, String> existing, final Map<String, String> added) {
    if (existing == null || added == null) {
      return;
    }
    for (Map.Entry<String, String> e : existing.entrySet()) {
      String value = added.get(e.getKey());
      if (value != null && !value.equals(e.getValue())) {
        throw new IllegalArgumentException(
            conflict + " key=" + e.getKey() + ", value1=" + e.getValue() + ", value2=" + value);
      }
    }
  }

  private static ResourceFlavor getResourceFlavor(
      final KubernetesClient client, final String name) {
    ResourceFlavor flavor = client.resources(ResourceFlavor.class).withName(name).get();
    if (flavor == null) {
      throw new KubernetesClientException(
          "Kueue ResourceFlavor " + name + " is not found.", HTTP_NOT_FOUND, null);
    }
    return flavor;
  }

  private static PodTemplateSpec podSetTemplate(final Workload workload, final String podSetName) {
    return workload.getSpec().getPodSets().stream()
        .filter(podSet -> podSetName.equals(podSet.getName()))
        .map(PodSet::getTemplate)
        .filter(Objects::nonNull)
        .findFirst()
        .orElseGet(PodTemplateSpec::new);
  }

  /**
   * Like Kueue's podset.Merge, the node selector, labels and annotations which Kueue assigned must
   * not change the ones of the pods.
   *
   * @param podSetInfos The resolved KueuePodSetInfo by the pod set name.
   * @param desired The Workload built for the resource, whose pod set templates have the node
   *     selectors, labels and annotations of the pods.
   * @throws IllegalArgumentException if a value of a KueuePodSetInfo conflicts with a pod set
   *     template. Like Kueue built-in integrations, this is permanent.
   */
  static void checkNoPodTemplateConflict(
      final Map<String, KueuePodSetInfo> podSetInfos, final Workload desired) {
    for (Map.Entry<String, KueuePodSetInfo> entry : podSetInfos.entrySet()) {
      PodTemplateSpec template = podSetTemplate(desired, entry.getKey());
      ObjectMeta metadata =
          template.getMetadata() == null ? new ObjectMeta() : template.getMetadata();
      PodSpec spec = template.getSpec() == null ? new PodSpec() : template.getSpec();
      KueuePodSetInfo info = entry.getValue();
      String conflict =
          "The Kueue ResourceFlavors and admission checks conflict with the "
              + entry.getKey()
              + " pods for the ";
      checkNoConflict(conflict + "node selector", spec.getNodeSelector(), info.nodeSelector());
      checkNoConflict(conflict + "labels", metadata.getLabels(), info.labels());
      checkNoConflict(conflict + "annotations", metadata.getAnnotations(), info.annotations());
    }
  }

  /**
   * Checks whether Kueue admitted the given Workload.
   *
   * @param workload The Workload to check.
   * @return True if the Workload has the `Admitted` condition with status `True`.
   */
  public static boolean isAdmitted(final Workload workload) {
    WorkloadStatus status = workload.getStatus();
    return status != null && status.isAdmitted();
  }

  /**
   * Checks whether an update of a Workload changes its admission. The Workload informer passes
   * only such updates, because Kueue updates the status of a pending Workload repeatedly, and the
   * reconciliations for them would use up the per-resource rate limit before the driver or the
   * master is observed. An eviction and a (de)activation count as a change of the admission, since
   * Kueue keeps the `Admitted` condition of an evicted Workload until its resources are released,
   * and a deactivated Workload holds its resources until it is reactivated.
   *
   * @param newWorkload The Workload after the update.
   * @param oldWorkload The Workload before the update.
   * @return True if exactly one of them is admitted, evicted, or deactivated.
   */
  public static boolean isAdmissionChanged(final Workload newWorkload, final Workload oldWorkload) {
    return isAdmitted(newWorkload) != isAdmitted(oldWorkload)
        || findEviction(newWorkload).isPresent() != findEviction(oldWorkload).isPresent()
        || isDeactivated(newWorkload) != isDeactivated(oldWorkload);
  }

  /**
   * Returns the `Evicted` condition of the given Workload if Kueue evicted it.
   *
   * @param workload The Workload to check.
   * @return The `Evicted` condition with status `True`, or empty if the Workload is not evicted.
   */
  public static Optional<Condition> findEviction(final Workload workload) {
    WorkloadStatus status = workload.getStatus();
    if (status == null || status.getConditions() == null) {
      return Optional.empty();
    }
    return status.getConditions().stream()
        .filter(
            c ->
                CONDITION_EVICTED.equalsIgnoreCase(c.getType())
                    && "True".equalsIgnoreCase(c.getStatus()))
        .findFirst();
  }

  /**
   * Checks whether the given Workload is deactivated by `spec.active` set to false, e.g. by a user
   * or by Kueue after too many retries. Kueue neither counts nor admits it until it is reactivated.
   *
   * @param workload The Workload to check.
   * @return True if the Workload is deactivated.
   */
  public static boolean isDeactivated(final Workload workload) {
    return Boolean.FALSE.equals(workload.getSpec().getActive());
  }

  /**
   * Returns how long Kueue still holds back the given Workload after an eviction, e.g. for the
   * backoff of a `PodsReadyTimeout` or of an admission check which asked for a retry. Deleting the
   * Workload drops the backoff with it, so an evicted Workload is kept until then. The requeue
   * count and the retry counts of the admission checks which Kueue records are lost anyway, since
   * a new Workload starts over, so the backoff of the next eviction does not grow.
   *
   * @param workload The Workload to check.
   * @return The time until `status.requeueState.requeueAt`, or zero if it is not in the future.
   */
  public static Duration remainingRequeueBackoff(final Workload workload) {
    WorkloadStatus status = workload.getStatus();
    if (status == null
        || status.getRequeueState() == null
        || status.getRequeueState().getRequeueAt() == null) {
      return Duration.ZERO;
    }
    Instant requeueAt;
    try {
      requeueAt = Instant.parse(status.getRequeueState().getRequeueAt());
    } catch (DateTimeParseException e) {
      log.warn(
          "Ignoring the requeue time of the Kueue Workload {} which cannot be parsed.",
          workload.getMetadata().getName(),
          e);
      return Duration.ZERO;
    }
    Duration remaining = Duration.between(Instant.now(), requeueAt);
    return remaining.isNegative() ? Duration.ZERO : remaining;
  }

  /**
   * Deletes the Workload of the given resource so that Kueue releases its quota, and reports
   * whether one was there to delete. Failures are logged only, because the Workload is garbage
   * collected with its owner anyway. Like {@link #deleteWorkloadOf}, this is a no-op without the
   * Kueue integration.
   *
   * @param client The KubernetesClient.
   * @param owner The SparkApplication or SparkCluster owning the Workload.
   * @return True if a Workload was deleted, false if there was none, the deletion failed, or the
   *     Kueue integration is disabled.
   */
  public static boolean releaseWorkload(final KubernetesClient client, final HasMetadata owner) {
    String name = KueueWorkloadFactory.getWorkloadName(owner);
    try {
      return deleteWorkloadOf(client, owner);
    } catch (KubernetesClientException e) {
      log.warn("Failed to release the Kueue Workload {}.", name, e);
      return false;
    }
  }

  /**
   * Deletes the Workload of the given resource and reports whether one was there to delete, unlike
   * {@link #releaseWorkload} without swallowing the failure. A Workload admitted before the queue
   * label of the owner was removed is deleted as well. One without Kueue installed is answered with
   * a 404, which the deletion ignores. Without the Kueue integration, Kueue is not accessed at all.
   *
   * @param client The KubernetesClient.
   * @param owner The SparkApplication or SparkCluster owning the Workload.
   * @return True if a Workload was deleted, false if there was none or the Kueue integration is
   *     disabled.
   * @throws KubernetesClientException if the Workload cannot be deleted.
   */
  public static boolean deleteWorkloadOf(final KubernetesClient client, final HasMetadata owner) {
    return KUEUE_ENABLED.getValue()
        && !client
            .resources(Workload.class)
            .inNamespace(owner.getMetadata().getNamespace())
            .withName(KueueWorkloadFactory.getWorkloadName(owner))
            .delete()
            .isEmpty();
  }

  /**
   * Records the Kueue `Finished` condition on the Workload of the given resource, so that Kueue
   * releases its quota while the Workload and the metrics of Kueue keep the finished attempt, and
   * reports whether it was recorded. Like the built-in Kueue integrations, the controller which
   * owns the resource is the one recording the condition, and it is recorded once: a Workload
   * which already has it is left alone.
   *
   * <p>A failure falls back to {@link #releaseWorkload}, which releases the quota by deleting the
   * Workload, at the cost of the record that a finished one keeps. The condition is recorded on a
   * path which is not reconciled again, so a failure that is only logged would hold the quota
   * until a user deletes the owner: the retain duration which would release it otherwise is
   * disabled by default. The fallback covers a rejected status update, such as a missing
   * permission for the `workloads/status` subresource, while an API server which is down rejects
   * the deletion as well, and that is logged like any other release failure.
   *
   * @param client The KubernetesClient.
   * @param owner The SparkApplication or SparkCluster owning the Workload.
   * @param success Whether the owner terminated successfully, which selects the reason of the
   *     condition like the `Succeeded` and `Failed` reasons of Kueue.
   * @param message The message of the condition, describing why the owner terminated.
   * @return True if the condition was recorded, false if there is no Workload, it is already
   *     finished, the update failed and the Workload was released instead, or the Kueue
   *     integration is disabled.
   */
  public static boolean finishWorkload(
      final KubernetesClient client,
      final HasMetadata owner,
      final boolean success,
      final String message) {
    if (!KUEUE_ENABLED.getValue()) {
      return false;
    }
    String name = KueueWorkloadFactory.getWorkloadName(owner);
    try {
      Workload workload =
          client
              .resources(Workload.class)
              .inNamespace(owner.getMetadata().getNamespace())
              .withName(name)
              .get();
      if (workload == null) {
        return false;
      }
      WorkloadStatus status = workload.getStatus();
      if (status != null && status.isFinished()) {
        return false;
      }
      client
          .resource(workload)
          .editStatus(
              current ->
                  putCondition(
                      current, CONDITION_FINISHED, success ? "Succeeded" : "Failed", message));
      return true;
    } catch (KubernetesClientException e) {
      log.warn("Failed to finish the Kueue Workload {}, releasing it instead.", name, e);
      releaseWorkload(client, owner);
      return false;
    }
  }

  /**
   * Records the Kueue `PodsReady` condition on the Workload of the resource of the given context
   * once as many pods of each pod set as its count are ready, or for the executors of an
   * application with dynamic allocation, as many as `spark.dynamicAllocation.minExecutors`, so
   * that the `waitForPodsReady` timeout of Kueue does not evict it, and with `blockAdmission`,
   * other workloads are admitted.
   * Unlike the built-in Kueue integrations, the condition is not set back to `False` when a pod is
   * lost later, e.g. an executor which Spark replaces, since an eviction would restart a running
   * cluster with its applications, or the attempt of a running application from scratch.
   *
   * <p>The informer cache answers whether the condition is still missing, so that a resource which
   * reports it already, or whose pods are not ready yet, costs no request. Like {@link
   * #finishWorkload}, the condition is recorded on the Workload which is read again, since the
   * cache may not have seen the condition recorded by an earlier reconciliation yet. The ready pods
   * are checked again against its pod sets, since the cache may still hold the Workload which it
   * replaced, e.g. for a resumed cluster with more workers. The update carries the resourceVersion
   * which was read, so it is rejected rather than overwriting a concurrent update by Kueue.
   *
   * <p>A failed request is not retried by the client, since the status update goes through the
   * admission webhook of Kueue, which fails it while Kueue is down, and the retries would hold the
   * reconciliation meanwhile. Like {@link #retryAfterRequestFailure}, a conflict with a concurrent
   * update and a transport level failure are retried shortly, while a persistent failure is
   * reported and retried with the default interval. Unlike {@link #finishWorkload}, the Workload is
   * not released, since the pods which it admitted are running.
   *
   * @param context The context of the running resource.
   * @return The progress to retry a failed recording with, or empty if it succeeded or is not
   *     needed, e.g. without an admitted Workload, before its pods are ready, or once it has the
   *     condition.
   */
  public static Optional<ReconcileProgress> recordPodsReady(final BaseContext<?> context) {
    Workload cached = context.getCachedKueueWorkload().orElse(null);
    if (!shouldRecordPodsReady(context, cached)) {
      return Optional.empty();
    }
    KubernetesClient client = KubernetesClientFactory.withoutRetries(context.getClient());
    String name = cached.getMetadata().getName();
    try {
      Workload workload = client.resource(cached).get();
      if (!shouldRecordPodsReady(context, workload)) {
        return Optional.empty();
      }
      // The reason and the message of the built-in Kueue integrations
      client
          .resource(workload)
          .editStatus(
              current ->
                  putCondition(
                      current,
                      CONDITION_PODS_READY,
                      "Started",
                      "All pods reached readiness and the workload is running"));
      log.info("Recorded the PodsReady condition of the Kueue Workload {}.", name);
      return Optional.empty();
    } catch (KubernetesClientException e) {
      String what = "Failed to record the PodsReady condition of Kueue Workload " + name;
      log.warn("{}, will retry.", what, e);
      if (e.getCode() == HTTP_CONFLICT || ReconcilerUtils.isTransientError(e)) {
        return Optional.of(
            ReconcileProgress.completeAndRequeueAfter(STALE_WORKLOAD_REQUEUE_INTERVAL));
      }
      EventUtils.warn(
          context.getEventRecorder(),
          EventUtils.REASON_KUEUE_PODS_READY_UPDATE_FAILED,
          what + ", will retry. " + EventUtils.describe(e));
      return Optional.of(ReconcileProgress.completeAndDefaultRequeue());
    }
  }

  /**
   * Checks whether the given Workload is admitted without the `PodsReady` condition, while enough
   * pods of each of its pod sets are ready, see {@link #countRequiredReadyPods}.
   */
  private static boolean shouldRecordPodsReady(
      final BaseContext<?> context, final Workload workload) {
    if (workload == null || !isAdmitted(workload) || workload.getStatus().isPodsReady()) {
      return false;
    }
    Map<String, Long> readyPods = context.countReadyPodsByRole();
    return workload.getSpec().getPodSets().stream()
        .allMatch(
            podSet ->
                readyPods.getOrDefault(podSet.getName(), 0L)
                    >= countRequiredReadyPods(workload, podSet));
  }

  /**
   * Returns how many pods of the given pod set of the Workload must be ready for the `PodsReady`
   * condition: its count, or for the executors of an application with dynamic allocation, the
   * minimum which the Workload records, see {@link
   * KueueWorkloadFactory#ANNOTATION_PODS_READY_EXECUTORS}.
   */
  static int countRequiredReadyPods(final Workload workload, final PodSet podSet) {
    String podsReadyExecutors = getPodsReadyExecutors(workload);
    if (podsReadyExecutors == null
        || !KueueWorkloadFactory.PODSET_EXECUTOR.equals(podSet.getName())) {
      return podSet.getCount();
    }
    return Integer.parseInt(podsReadyExecutors);
  }

  private static Workload putCondition(
      final Workload workload, final String type, final String reason, final String message) {
    WorkloadStatus status = workload.getStatus();
    if (status == null) {
      status = new WorkloadStatus();
      workload.setStatus(status);
    }
    List<Condition> conditions = new ArrayList<>();
    if (status.getConditions() != null) {
      // Like Kueue's SetStatusCondition, an existing condition of the type is replaced rather than
      // kept: the conditions are a map keyed by the type, so the API server rejects a second entry
      // of it. The type is compared as `isFinished` and `isPodsReady` do, which do not guard such
      // an entry unless its status is `True`.
      status.getConditions().stream()
          .filter(condition -> !type.equalsIgnoreCase(condition.getType()))
          .forEach(conditions::add);
    }
    conditions.add(
        new ConditionBuilder()
            .withType(type)
            .withStatus("True")
            .withReason(reason)
            .withMessage(message)
            .withLastTransitionTime(Instant.now().truncatedTo(ChronoUnit.SECONDS).toString())
            .withObservedGeneration(workload.getMetadata().getGeneration())
            .build());
    status.setConditions(conditions);
    return workload;
  }

  private static void deleteWorkload(final KubernetesClient client, final Workload workload) {
    // Do not wait for the deletion, which Kueue may delay with its finalizer.
    client.resource(workload).delete();
  }

  /**
   * Hashes the pod sets of the desired Workload with sorted map keys. The hash is stored as an
   * annotation at creation, so the comparison does not depend on the defaulting applied to the
   * stored pod sets.
   */
  static String hashPodSets(final Workload workload) {
    try {
      String json =
          ModelUtils.objectMapper
              .writer()
              .with(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
              .writeValueAsString(workload.getSpec().getPodSets());
      byte[] digest =
          MessageDigest.getInstance("SHA-256").digest(json.getBytes(StandardCharsets.UTF_8));
      return HexFormat.of().formatHex(digest);
    } catch (JsonProcessingException | NoSuchAlgorithmException e) {
      throw new IllegalStateException("Failed to hash the pod sets of the Kueue Workload.", e);
    }
  }

  private static String controllerUid(final Workload workload) {
    List<OwnerReference> ownerReferences = workload.getMetadata().getOwnerReferences();
    if (ownerReferences == null) {
      return null;
    }
    return ownerReferences.stream()
        .filter(reference -> Boolean.TRUE.equals(reference.getController()))
        .map(OwnerReference::getUid)
        .findFirst()
        .orElse(null);
  }
}
