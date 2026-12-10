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

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.api.model.Pod;
import lombok.extern.slf4j.Slf4j;

import org.apache.spark.k8s.operator.Constants;
import org.apache.spark.k8s.operator.SparkAppSubmissionWorker;
import org.apache.spark.k8s.operator.SparkApplication;
import org.apache.spark.k8s.operator.status.ApplicationState;
import org.apache.spark.k8s.operator.status.ApplicationStateSummary;
import org.apache.spark.k8s.operator.status.ApplicationStatus;
import org.apache.spark.k8s.operator.status.ExecutorState;

/**
 * Infers the state of each executor of a Spark application from its pods, for its {@code
 * status.executorState}: each executor pod of the current attempt, see {@link CurrentAttempt}, is
 * recorded with the state of its phase, and an executor which was recorded is kept after its pod is
 * gone. The number of recorded executors is bounded by evicting the oldest executors which are gone
 * first.
 */
@Slf4j
public final class ExecutorStateUtils {

  /** The Spark configuration which sets the application id, see {@link #currentAttemptAppId}. */
  private static final String SPARK_APP_ID_CONF = "spark.app.id";

  /**
   * The largest number of executors which {@code status.executorState} records, see {@link
   * #effectiveMaxTrackedExecutorPerApp}. At about 85 to 140 bytes per entry, including its entry in
   * {@code managedFields}, it keeps the status well below the request size limit of etcd.
   */
  public static final int MAX_TRACKED_EXECUTOR_PER_APP_LIMIT = 5000;

  /** The states in which the driver of the current attempt is running. */
  private static final Set<ApplicationStateSummary> DRIVER_RUNNING_STATES =
      EnumSet.of(
          ApplicationStateSummary.DriverStarted,
          ApplicationStateSummary.DriverReady,
          ApplicationStateSummary.InitializedBelowThresholdExecutors,
          ApplicationStateSummary.RunningHealthy,
          ApplicationStateSummary.RunningWithPartialCapacity,
          ApplicationStateSummary.RunningWithBelowThresholdExecutors);

  /** Orders pods by creation time, newest first, and then by name. */
  private static final Comparator<Pod> NEWEST_FIRST =
      Comparator.<Pod, Instant>comparing(ExecutorStateUtils::creationTime)
          .reversed()
          .thenComparing(pod -> pod.getMetadata().getName());

  private ExecutorStateUtils() {}

  /**
   * Tells the executor pods of the current attempt of an application apart from those of a previous
   * attempt, or of a deleted application with the same name. The operator makes the application the
   * owner of its driver pod, and Spark makes the driver pod the owner of its executor pods. So
   * while the driver pod of the current attempt exists, the executor pods of the attempt are those
   * it owns, directly with the default allocator, or through the StatefulSet or the Deployment and
   * its ReplicaSet which the driver pod owns with the StatefulSet or Deployment allocator, see
   * {@link ExecutorOwners}. That driver pod is the newest pod with the driver labels which the
   * application owns,
   * which has the Spark application id of the attempt, see {@link #currentAttemptAppId}, and which
   * was not created before the attempt started, see {@link #attemptStart}. The last condition tells
   * the driver pod of a previous attempt apart when it has the same name and application id, e.g.
   * with a configured {@code spark.app.id}, while it is still being deleted.
   *
   * <p>Before that driver pod exists, no executor pod belongs to the attempt. Once it is gone, e.g.
   * when the application stopped, while its executor pods are still being deleted, they are told
   * apart by the Spark application id of the attempt and by not being created before the attempt
   * started, but only if the attempt had an executor pod before, so that an attempt which starts
   * does not take the executor pods of a previous attempt or of a deleted application with the same
   * name.
   */
  public static final class CurrentAttempt {
    private final String sparkAppId;
    private final String driverUid;
    private final boolean afterDriver;
    private final Instant started;
    private final Owners owners;

    /**
     * Finds the owners of the object which an owner reference names, see {@link ExecutorOwners}.
     */
    @FunctionalInterface
    public interface Owners {
      /**
       * Returns the owner references of the object which an owner reference names.
       *
       * @param reference The owner reference of a StatefulSet, a ReplicaSet or a Deployment.
       * @return Its owner references, or none if they are not known.
       */
      List<OwnerReference> lookUp(OwnerReference reference);
    }

    private CurrentAttempt(
        final String sparkAppId,
        final String driverUid,
        final boolean afterDriver,
        final Instant started,
        final Owners owners) {
      this.sparkAppId = sparkAppId;
      this.driverUid = driverUid;
      this.afterDriver = afterDriver;
      this.started = started;
      this.owners = owners;
    }

    /**
     * Returns the current attempt of the application, whose executor pods its driver pod owns
     * directly, as with the default allocator.
     *
     * @param app The Spark application, with the executors recorded so far.
     * @param driverPods The driver pods of the application, of any attempt.
     * @return The current attempt.
     */
    public static CurrentAttempt forApplication(
        final SparkApplication app, final Collection<Pod> driverPods) {
      return forApplication(app, driverPods, reference -> List.of());
    }

    /**
     * Returns the current attempt of the application.
     *
     * @param app The Spark application, with the executors recorded so far.
     * @param driverPods The driver pods of the application, of any attempt.
     * @param owners Finds the owners of the StatefulSets, ReplicaSets and Deployments which own
     *     executor pods.
     * @return The current attempt.
     */
    public static CurrentAttempt forApplication(
        final SparkApplication app, final Collection<Pod> driverPods, final Owners owners) {
      String sparkAppId = currentAttemptAppId(app);
      ApplicationStatus status = app.getStatus();
      Instant started = attemptStart(status);
      Pod driver = null;
      for (Pod pod : driverPods) {
        if (sparkAppId.equals(pod.getMetadata().getLabels().get(Constants.LABEL_SPARK_APP_ID))
            && isOwnedBy(pod.getMetadata().getOwnerReferences(), app.getMetadata().getUid())
            && !creationTime(pod).isBefore(started)
            && (driver == null || NEWEST_FIRST.compare(pod, driver) < 0)) {
          driver = pod;
        }
      }
      boolean hadExecutors =
          status.getActiveExecutors() != null
              || status.getMaxExecutorId() != null
              || !status.getExecutorState().isEmpty();
      return new CurrentAttempt(
          sparkAppId,
          driver == null ? null : driver.getMetadata().getUid(),
          driver == null && hadExecutors,
          started,
          owners);
    }

    /**
     * Checks whether an executor pod belongs to the current attempt.
     *
     * @param executorPod The executor pod.
     * @return True if it belongs to the current attempt.
     */
    public boolean owns(final Pod executorPod) {
      return owns(
          executorPod.getMetadata().getLabels().get(Constants.LABEL_SPARK_APP_ID),
          executorPod.getMetadata().getOwnerReferences(),
          creationTime(executorPod));
    }

    /**
     * Checks whether a deleted executor pod belonged to the current attempt, like {@link
     * #owns(Pod)}, so that the deleted executor pods of a previous attempt, or of a deleted
     * application with the same name, are not recorded.
     *
     * @param executor The deleted executor pod.
     * @return True if it belonged to the current attempt.
     */
    public boolean owns(final DeletedExecutorPods.DeletedExecutor executor) {
      return owns(executor.sparkAppId(), executor.ownerReferences(), executor.created());
    }

    private boolean owns(
        final String executorAppId, final List<OwnerReference> references, final Instant created) {
      if (driverUid != null) {
        return isOwnedByDriver(references, 0);
      }
      return afterDriver && sparkAppId.equals(executorAppId) && !created.isBefore(started);
    }

    /**
     * Checks whether the driver pod owns an object with the given owner references, directly or
     * through at most two StatefulSets, ReplicaSets or Deployments: pod, ReplicaSet, Deployment.
     */
    private boolean isOwnedByDriver(final List<OwnerReference> references, final int depth) {
      if (isOwnedBy(references, driverUid)) {
        return true;
      }
      if (references == null || depth >= 2) {
        return false;
      }
      for (OwnerReference reference : references) {
        if (ExecutorOwners.isIntermediate(reference)
            && isOwnedByDriver(owners.lookUp(reference), depth + 1)) {
          return true;
        }
      }
      return false;
    }
  }

  /**
   * Returns when the current attempt of an application started: the time of its first state,
   * Submitted or ScheduledToRestart, truncated to seconds like the creation time of a pod. The pods
   * of the attempt are created after it.
   *
   * @param status The status of the application.
   * @return When the current attempt started, or the earliest instant if it is not known.
   */
  static Instant attemptStart(final ApplicationStatus status) {
    for (ApplicationState state : status.getStateTransitionHistory().reversed().values()) {
      if (state.getCurrentStateSummary().isInitializing()) {
        return state.getLastTransitionTime() == null
            ? Instant.MIN
            : Instant.parse(state.getLastTransitionTime()).truncatedTo(ChronoUnit.SECONDS);
      }
    }
    return Instant.MIN;
  }

  /**
   * Checks whether the current attempt of an application succeeded: its latest stopping state since
   * the attempt started is Succeeded, also once it retains or releases its resources.
   *
   * @param status The status of the application.
   * @return True if the current attempt succeeded.
   */
  static boolean hasCurrentAttemptSucceeded(final ApplicationStatus status) {
    for (ApplicationState state : status.getStateTransitionHistory().reversed().values()) {
      ApplicationStateSummary summary = state.getCurrentStateSummary();
      if (summary.isStopping()) {
        return ApplicationStateSummary.Succeeded == summary;
      }
      if (summary.isInitializing()) {
        return false;
      }
    }
    return false;
  }

  private static boolean isOwnedBy(final List<OwnerReference> owners, final String ownerUid) {
    if (owners == null || ownerUid == null) {
      return false;
    }
    for (OwnerReference owner : owners) {
      if (ownerUid.equals(owner.getUid())) {
        return true;
      }
    }
    return false;
  }

  /**
   * Returns the number of executors which {@code status.executorState} records at most, from the
   * configured {@code maxTrackedExecutorPerApp}: up to {@link #MAX_TRACKED_EXECUTOR_PER_APP_LIMIT},
   * which a non-positive value also stands for, so that the status cannot outgrow the size limit
   * of a Kubernetes object.
   *
   * @param configured The configured maxTrackedExecutorPerApp.
   * @return The number of executors to record at most, between 1 and the limit.
   */
  public static int effectiveMaxTrackedExecutorPerApp(final int configured) {
    return configured <= 0
        ? MAX_TRACKED_EXECUTOR_PER_APP_LIMIT
        : Math.min(configured, MAX_TRACKED_EXECUTOR_PER_APP_LIMIT);
  }

  /**
   * Returns the creation time of a resource, or the earliest instant if it is not set.
   *
   * @param resource The resource.
   * @return The creation time.
   */
  static Instant creationTime(final HasMetadata resource) {
    String created = resource.getMetadata().getCreationTimestamp();
    return created == null ? Instant.MIN : Instant.parse(created);
  }

  /**
   * Returns the state of an executor from the phase of its pod.
   *
   * @param pod The executor pod.
   * @return PENDING, RUNNING, COMPLETED or FAILED for the phases Pending, Running, Succeeded and
   *     Failed, and UNKNOWN for any other phase.
   */
  public static ExecutorState fromPodPhase(final Pod pod) {
    String phase = pod.getStatus() == null ? null : pod.getStatus().getPhase();
    if (phase == null) {
      return ExecutorState.UNKNOWN;
    }
    return switch (phase) {
      case "Pending" -> ExecutorState.PENDING;
      case "Running" -> ExecutorState.RUNNING;
      case "Succeeded" -> ExecutorState.COMPLETED;
      case "Failed" -> ExecutorState.FAILED;
      default -> ExecutorState.UNKNOWN;
    };
  }

  /**
   * Returns the executor states of the application after observing its executor pods, without any
   * deleted executor pods, see {@link #observe(SparkApplication, Collection, Collection, int)}.
   *
   * @param app The Spark application, with the executor states recorded so far.
   * @param executorPods The executor pods of the current attempt, see {@link CurrentAttempt}.
   * @param maxTrackedExecutorPerApp The maximum number of executors to record, see {@link
   *     #effectiveMaxTrackedExecutorPerApp}.
   * @return The executor states by executor pod name.
   */
  public static SortedMap<String, ExecutorState> observe(
      final SparkApplication app,
      final Collection<Pod> executorPods,
      final int maxTrackedExecutorPerApp) {
    return observe(app, executorPods, List.of(), maxTrackedExecutorPerApp);
  }

  /**
   * Returns the executor states of the application after observing its executor pods, and the
   * executor pods which were deleted since the executor states were last recorded.
   *
   * <ul>
   *   <li>A deleted executor pod which completed or failed is recorded as COMPLETED or FAILED,
   *       whatever was recorded for it.
   *   <li>An executor pod is recorded with the state of its phase.
   *   <li>A recorded executor which has not terminated and whose pod is gone is kept as UNKNOWN
   *       while the driver is running, as COMPLETED after the application succeeded, and as
   *       FAILED otherwise. The executors of an application which terminated are not observed any
   *       more, see {@link ApplicationStatus#appendNewState}.
   *   <li>Any other recorded executor is kept as it is.
   *   <li>The executor states are then bounded to maxTrackedExecutorPerApp entries, see {@link
   *       #enforceCap}. If pending or running executors are left out, a warning is logged, unless
   *       the executor states are the same as those recorded, e.g. when the same executors were
   *       left out when they were last recorded.
   * </ul>
   *
   * @param app The Spark application, with the executor states recorded so far.
   * @param executorPods The executor pods of the current attempt, see {@link CurrentAttempt}.
   * @param deletedExecutors The final states of the executor pods of the current attempt which were
   *     deleted, see {@link DeletedExecutorPods} and {@link CurrentAttempt}.
   * @param maxTrackedExecutorPerApp The maximum number of executors to record, see {@link
   *     #effectiveMaxTrackedExecutorPerApp}.
   * @return The executor states by executor pod name.
   */
  public static SortedMap<String, ExecutorState> observe(
      final SparkApplication app,
      final Collection<Pod> executorPods,
      final Collection<DeletedExecutorPods.DeletedExecutor> deletedExecutors,
      final int maxTrackedExecutorPerApp) {
    ApplicationStatus status = app.getStatus();
    SortedMap<String, ExecutorState> executorState = new TreeMap<>(status.getExecutorState());
    Set<String> observed = new HashSet<>();
    for (DeletedExecutorPods.DeletedExecutor deleted : deletedExecutors) {
      executorState.put(deleted.podName(), deleted.state());
      observed.add(deleted.podName());
    }
    for (Pod pod : executorPods) {
      String name = pod.getMetadata().getName();
      executorState.put(name, fromPodPhase(pod));
      observed.add(name);
    }
    ApplicationStateSummary currentState = status.getCurrentState().getCurrentStateSummary();
    for (Map.Entry<String, ExecutorState> entry : status.getExecutorState().entrySet()) {
      if (entry.getValue().isTerminated() || observed.contains(entry.getKey())) {
        continue;
      }
      if (DRIVER_RUNNING_STATES.contains(currentState)) {
        executorState.put(entry.getKey(), ExecutorState.UNKNOWN);
      } else if (hasCurrentAttemptSucceeded(status)) {
        executorState.put(entry.getKey(), ExecutorState.COMPLETED);
      } else {
        executorState.put(entry.getKey(), ExecutorState.FAILED);
      }
    }
    int dropped = enforceCap(executorState, maxTrackedExecutorPerApp);
    // Logged when the executor states change, rather than in every reconciliation which drops the
    // same executors again
    if (dropped > 0 && !executorState.equals(status.getExecutorState())) {
      log.warn(
          "Dropped {} pending or running executors of {}/{} from status.executorState, since its "
              + "limit of {} is taken by pending or running executors",
          dropped,
          app.getMetadata().getNamespace(),
          app.getMetadata().getName(),
          maxTrackedExecutorPerApp);
    }
    return executorState;
  }

  /**
   * Bounds the executor states to maxTrackedExecutorPerApp entries. The executors which are gone,
   * i.e. COMPLETED, FAILED or UNKNOWN, are evicted first, oldest first. If the executors which are
   * still pending or running exceed the limit by themselves, the newest of them are evicted. Spark
   * assigns increasing executor ids within an application, so a lower id is an older executor.
   * Ties, including names without an id, are broken by name, so that the same executors are evicted
   * in each reconciliation.
   *
   * @param executorState The executor states to bound, in place.
   * @param maxTrackedExecutorPerApp The maximum number of entries, a positive number.
   * @return The number of pending or running executors which were evicted.
   */
  static int enforceCap(
      final SortedMap<String, ExecutorState> executorState, final int maxTrackedExecutorPerApp) {
    if (executorState.size() <= maxTrackedExecutorPerApp) {
      return 0;
    }
    Comparator<String> oldestFirst =
        Comparator.<String>comparingLong(ExecutorStateUtils::executorIdFromPodName)
            .thenComparing(Comparator.<String>naturalOrder());
    List<String> gone = new ArrayList<>();
    List<String> live = new ArrayList<>();
    for (Map.Entry<String, ExecutorState> entry : executorState.entrySet()) {
      if (entry.getValue().isTerminated() || ExecutorState.UNKNOWN == entry.getValue()) {
        gone.add(entry.getKey());
      } else {
        live.add(entry.getKey());
      }
    }
    gone.sort(oldestFirst);
    for (String name : gone) {
      if (executorState.size() <= maxTrackedExecutorPerApp) {
        return 0;
      }
      executorState.remove(name);
    }
    live.sort(
        Comparator.<String>comparingLong(ExecutorStateUtils::executorIdFromPodName)
            .reversed()
            .thenComparing(Comparator.<String>naturalOrder()));
    int dropped = 0;
    for (String name : live) {
      if (executorState.size() <= maxTrackedExecutorPerApp) {
        break;
      }
      executorState.remove(name);
      dropped++;
    }
    return dropped;
  }


  /**
   * Returns the number of active executors, for {@code status.activeExecutors}: the executor pods
   * which are pending, including those held by a scheduling gate, or running, including those being
   * deleted. It is counted from the pods, so it does not depend on the bound of the executor
   * states.
   *
   * @param executorPods The executor pods of the current attempt, see {@link CurrentAttempt}.
   * @return The number of active executors.
   */
  public static int countActiveExecutors(final Collection<Pod> executorPods) {
    int active = 0;
    for (Pod pod : executorPods) {
      ExecutorState state = fromPodPhase(pod);
      if (ExecutorState.PENDING == state || ExecutorState.RUNNING == state) {
        active++;
      }
    }
    return active;
  }

  /**
   * Returns the number of ready executors, for {@code status.readyExecutors}: the executor pods
   * which are running and ready, see {@link PodUtils#isPodReady}, and not being deleted. Unlike the
   * active executors, it leaves out the pending executors and those being deleted, so that it tells
   * whether the executors have started.
   *
   * @param executorPods The executor pods of the current attempt, see {@link CurrentAttempt}.
   * @return The number of ready executors.
   */
  public static int countReadyExecutors(final Collection<Pod> executorPods) {
    int ready = 0;
    for (Pod pod : executorPods) {
      if (pod.getMetadata().getDeletionTimestamp() == null && PodUtils.isPodReady(pod)) {
        ready++;
      }
    }
    return ready;
  }

  /**
   * Returns the highest executor ID among the executor pods, see {@link #executorId}.
   *
   * @param executorPods The executor pods of the current attempt, see {@link CurrentAttempt}.
   * @return The highest executor ID, or empty if no executor pod has one yet.
   */
  public static OptionalLong highestExecutorId(final Collection<Pod> executorPods) {
    OptionalLong highest = OptionalLong.empty();
    for (Pod pod : executorPods) {
      OptionalLong id = executorId(pod);
      if (id.isPresent() && (highest.isEmpty() || id.getAsLong() > highest.getAsLong())) {
        highest = id;
      }
    }
    return highest;
  }

  /**
   * Returns the executor ID of an executor pod: its {@link Constants#LABEL_SPARK_EXECUTOR_ID}
   * label, if it is a positive number. Like Spark, a pod whose label is missing or not a number has
   * no ID yet, e.g. a pod of Spark's Deployment or StatefulSet allocator, which is created with the
   * label {@code EXECID} and relabeled once its executor gets an ID from the driver. The name of
   * such a pod does not carry the ID either.
   *
   * @param pod The executor pod.
   * @return The executor ID, or empty if it has none yet.
   */
  static OptionalLong executorId(final Pod pod) {
    String value = pod.getMetadata().getLabels().get(Constants.LABEL_SPARK_EXECUTOR_ID);
    if (value == null) {
      return OptionalLong.empty();
    }
    try {
      long id = Long.parseLong(value.trim());
      return id > 0 ? OptionalLong.of(id) : OptionalLong.empty();
    } catch (NumberFormatException e) {
      return OptionalLong.empty();
    }
  }

  /**
   * Returns the Spark application id of the current attempt, which Spark sets as the {@link
   * Constants#LABEL_SPARK_APP_ID} label of its driver and executor pods. The operator generates a
   * different id for each attempt, unless the application sets {@code spark.app.id} itself.
   *
   * @param app The Spark application.
   * @return The Spark application id of the current attempt.
   */
  static String currentAttemptAppId(final SparkApplication app) {
    String configured = app.getSpec().getSparkConf().get(SPARK_APP_ID_CONF);
    if (configured == null) {
      return SparkAppSubmissionWorker.generateSparkAppId(app);
    }
    return configured;
  }

  /**
   * Returns the id of an executor from the trailing digits of its pod name, e.g. 12 for {@code
   * pi-0-exec-12}, or 0 if the name does not end with digits. It only orders the executors to evict
   * in {@link #enforceCap}: the executor states are keyed by pod name, and the pods of the
   * executors which are gone cannot be read any more.
   *
   * @param podName The name of the executor pod.
   * @return The executor id, or 0.
   */
  static long executorIdFromPodName(final String podName) {
    int start = podName.length();
    while (start > 0 && isAsciiDigit(podName.charAt(start - 1))) {
      start--;
    }
    if (start == podName.length()) {
      return 0L;
    }
    try {
      return Long.parseLong(podName.substring(start));
    } catch (NumberFormatException e) {
      return Long.MAX_VALUE;
    }
  }

  private static boolean isAsciiDigit(final char c) {
    return c >= '0' && c <= '9';
  }
}
