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

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.api.model.Pod;
import io.javaoperatorsdk.operator.processing.event.ResourceID;

import org.apache.spark.k8s.operator.Constants;
import org.apache.spark.k8s.operator.SparkApplication;
import org.apache.spark.k8s.operator.status.ExecutorState;

/**
 * Remembers the final state of the executor pods which were deleted, until the executor states of
 * their application are recorded. An executor pod usually completes when it is deleted, and is gone
 * from the informer cache soon after, so a reconciliation which runs after that would not see that
 * it completed or failed, and would record it as UNKNOWN. The informer delivers the last state of a
 * deleted pod with its delete event, which is recorded here.
 *
 * <p>Only the pods which completed or failed are remembered, only while their application exists
 * and is not being deleted, and only in memory: after an operator restart, the executors which were
 * deleted meanwhile are inferred as before. A deleted pod is forgotten once it is recorded, or
 * after {@link #RETENTION} otherwise, e.g. on a standby replica under leader election, which
 * watches the pods but does not reconcile. Each application keeps at most {@link
 * #MAX_PER_APPLICATION} deleted pods, dropping the oldest.
 */
public final class DeletedExecutorPods {
  /** How long a deleted pod is remembered if no reconciliation records it. */
  static final Duration RETENTION = Duration.ofMinutes(10);

  /** How many deleted pods each application keeps at most. */
  static final int MAX_PER_APPLICATION = ExecutorStateUtils.MAX_TRACKED_EXECUTOR_PER_APP_LIMIT;

  /** How often the deleted pods of every application are looked at for expiry. */
  private static final Duration SWEEP_INTERVAL = Duration.ofMinutes(1);

  private final ConcurrentMap<ResourceID, ConcurrentMap<String, DeletedExecutor>> byApplication =
      new ConcurrentHashMap<>();
  private final Clock clock;
  private final AtomicReference<Instant> nextSweep = new AtomicReference<>(Instant.MIN);

  /** Creates an empty instance. */
  public DeletedExecutorPods() {
    this(Clock.systemUTC());
  }

  DeletedExecutorPods(final Clock clock) {
    this.clock = clock;
  }

  /**
   * The final state of an executor pod which was deleted.
   *
   * @param podName The name of the executor pod.
   * @param sparkAppId The Spark application id of the pod, see {@link
   *     Constants#LABEL_SPARK_APP_ID}.
   * @param ownerReferences The owner references of the pod, which name its driver pod.
   * @param created The creation time of the pod.
   * @param state The state of the executor, COMPLETED or FAILED.
   * @param recorded When the deletion was recorded here.
   */
  public record DeletedExecutor(
      String podName,
      String sparkAppId,
      List<OwnerReference> ownerReferences,
      Instant created,
      ExecutorState state,
      Instant recorded) {}

  /**
   * Remembers a deleted pod if it is an executor pod of a Spark application which completed or
   * failed, and the application exists and is not being deleted. Other pods are ignored, so that
   * the executor pods which go away after their application is deleted are not remembered.
   *
   * @param pod The last state of the deleted pod.
   * @param applications Finds a SparkApplication by its id, e.g. in the informer cache.
   */
  public void record(
      final Pod pod, final Function<ResourceID, Optional<SparkApplication>> applications) {
    Map<String, String> labels = pod.getMetadata().getLabels();
    if (labels == null
        || !Constants.LABEL_SPARK_ROLE_EXECUTOR_VALUE.equals(
            labels.get(Constants.LABEL_SPARK_ROLE_NAME))) {
      return;
    }
    String appName = labels.get(Constants.LABEL_SPARK_APPLICATION_NAME);
    ExecutorState state = ExecutorStateUtils.fromPodPhase(pod);
    if (appName == null || !state.isTerminated()) {
      return;
    }
    ResourceID application = new ResourceID(appName, pod.getMetadata().getNamespace());
    Optional<SparkApplication> app = applications.apply(application);
    if (app.isEmpty() || app.get().getMetadata().getDeletionTimestamp() != null) {
      return;
    }
    Instant now = clock.instant();
    String podName = pod.getMetadata().getName();
    List<OwnerReference> owners = pod.getMetadata().getOwnerReferences();
    DeletedExecutor executor =
        new DeletedExecutor(
            podName,
            labels.get(Constants.LABEL_SPARK_APP_ID),
            owners == null ? List.of() : List.copyOf(owners),
            ExecutorStateUtils.creationTime(pod),
            state,
            now);
    // Atomically with remove, which drops the map of an application once it is empty
    byApplication.compute(
        application,
        (id, remembered) -> {
          ConcurrentMap<String, DeletedExecutor> executors =
              remembered == null ? new ConcurrentHashMap<>() : remembered;
          executors.put(podName, executor);
          while (executors.size() > MAX_PER_APPLICATION) {
            executors.values().stream()
                .min(Comparator.comparing(DeletedExecutor::recorded))
                .ifPresent(oldest -> executors.remove(oldest.podName(), oldest));
          }
          return executors;
        });
    sweep(now);
  }

  /**
   * Returns the deleted executors of an application which are remembered and not expired.
   *
   * @param application The id of the SparkApplication.
   * @return The deleted executors, possibly empty.
   */
  public Collection<DeletedExecutor> get(final ResourceID application) {
    ConcurrentMap<String, DeletedExecutor> executors = byApplication.get(application);
    if (executors == null) {
      return List.of();
    }
    Instant expiry = clock.instant().minus(RETENTION);
    return executors.values().stream().filter(e -> !e.recorded().isBefore(expiry)).toList();
  }

  /**
   * Forgets the given deleted executors of an application, once their states are recorded. An
   * executor which was remembered again meanwhile is kept.
   *
   * @param application The id of the SparkApplication.
   * @param executors The deleted executors to forget, as returned by {@link #get}.
   */
  public void remove(final ResourceID application, final Collection<DeletedExecutor> executors) {
    if (executors.isEmpty()) {
      return;
    }
    byApplication.computeIfPresent(
        application,
        (id, remembered) -> {
          for (DeletedExecutor executor : executors) {
            remembered.remove(executor.podName(), executor);
          }
          // No mapping is left for an application without remembered executors
          return remembered.isEmpty() ? null : remembered;
        });
  }

  /**
   * Forgets all the deleted executors of an application, e.g. when it is deleted.
   *
   * @param application The id of the SparkApplication.
   */
  public void clear(final ResourceID application) {
    byApplication.remove(application);
  }

  /**
   * Forgets the deleted executors of every application which expired, at most once per {@link
   * #SWEEP_INTERVAL}.
   *
   * @param now The current time.
   */
  private void sweep(final Instant now) {
    Instant due = nextSweep.get();
    if (now.isBefore(due) || !nextSweep.compareAndSet(due, now.plus(SWEEP_INTERVAL))) {
      return;
    }
    Instant expiry = now.minus(RETENTION);
    for (ResourceID application : byApplication.keySet()) {
      byApplication.computeIfPresent(
          application,
          (id, remembered) -> {
            remembered.values().removeIf(e -> e.recorded().isBefore(expiry));
            return remembered.isEmpty() ? null : remembered;
          });
    }
  }
}
