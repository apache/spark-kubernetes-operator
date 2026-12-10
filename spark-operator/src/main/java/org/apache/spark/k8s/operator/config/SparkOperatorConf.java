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

package org.apache.spark.k8s.operator.config;

import java.time.Duration;

import io.javaoperatorsdk.operator.api.config.LeaderElectionConfiguration;
import io.javaoperatorsdk.operator.processing.event.rate.LinearRateLimiter;
import io.javaoperatorsdk.operator.processing.event.rate.RateLimiter;
import io.javaoperatorsdk.operator.processing.retry.GenericRetry;
import lombok.extern.slf4j.Slf4j;

import org.apache.spark.k8s.operator.utils.Utils;

/** Spark Operator Configuration options. */
@Slf4j
public final class SparkOperatorConf {
  public static final ConfigOption<Boolean> LOG_CONF =
      ConfigOption.<Boolean>builder()
          .key("spark.logConf")
          .enableDynamicOverride(false)
          .description("When enabled, operator will print configurations")
          .typeParameterClass(Boolean.class)
          .defaultValue(false)
          .build();

  /**
   * Regex to decide which parts of configuration properties contain sensitive information, whose
   * values are redacted in operator logs. Reuses Spark's {@code spark.redaction.regex}
   * configuration key and the default pattern of Apache Spark 4.3.0.
   */
  public static final ConfigOption<String> REDACTION_REGEX =
      ConfigOption.<String>builder()
          .key("spark.redaction.regex")
          // Intentionally not dynamically overridable: a runtime override of the redaction
          // pattern could weaken or disable log redaction, so this is only read at startup.
          .enableDynamicOverride(false)
          .description(
              "Regex to decide which parts of configuration properties contain sensitive "
                  + "information, whose values would be redacted in operator logs. This reuses "
                  + "Spark's redaction configuration key and the default pattern of Apache "
                  + "Spark 4.3.0.")
          .typeParameterClass(String.class)
          .defaultValue("(?i)secret|password|token|access[.]?key|credential")
          .build();

  /**
   * Interval (in seconds) between periodic System.gc() invocations. Set to 0 or a negative value
   * to disable.
   */
  public static final ConfigOption<Long> PERIODIC_GC_INTERVAL_SECONDS =
      ConfigOption.<Long>builder()
          .key("spark.kubernetes.operator.periodicGC.intervalSeconds")
          .enableDynamicOverride(false)
          .description(
              "Interval (in seconds) between periodic System.gc() invocations. "
                  + "Set to 0 or a negative value to disable. Note that System.gc() is a no-op "
                  + "if JVM is started with -XX:+DisableExplicitGC.")
          .typeParameterClass(Long.class)
          .defaultValue(1800L)
          .build();

  /** Name of the operator. */
  public static final ConfigOption<String> OPERATOR_APP_NAME =
      ConfigOption.<String>builder()
          .key("spark.kubernetes.operator.name")
          .enableDynamicOverride(false)
          .description("Name of the operator.")
          .typeParameterClass(String.class)
          .defaultValue("spark-kubernetes-operator")
          .build();

  /** Namespace that operator is deployed within. */
  public static final ConfigOption<String> OPERATOR_NAMESPACE =
      ConfigOption.<String>builder()
          .key("spark.kubernetes.operator.namespace")
          .enableDynamicOverride(false)
          .description("Namespace that operator is deployed within.")
          .typeParameterClass(String.class)
          .defaultValue("default")
          .build();

  /**
   * Comma-separated list of namespaces that the operator would be watching for Spark resources. If
   * set to '*', operator would watch all namespaces.
   */
  public static final ConfigOption<String> OPERATOR_WATCHED_NAMESPACES =
      ConfigOption.<String>builder()
          .key("spark.kubernetes.operator.watchedNamespaces")
          .enableDynamicOverride(true)
          .description(
              "Comma-separated list of namespaces that the operator would be watching for "
                  + "Spark resources. If set to '*', operator would watch all namespaces.")
          .typeParameterClass(String.class)
          .defaultValue("default")
          .build();

  /**
   * A label selector that identifies a set of Spark custom resources for the operator to
   * reconcile. If not set or set to empty string, operator would reconcile all Spark Apps
   * and Clusters.
   */
  public static final ConfigOption<String> OPERATOR_RECONCILER_LABEL_SELECTOR =
      ConfigOption.<String>builder()
          .key("spark.kubernetes.operator.reconciler.labelSelector")
          .enableDynamicOverride(false)
          .description(
              "A label selector that identifies a set of Spark custom resources for the " +
                  "operator to reconcile. If not set or set to empty string, operator would " +
                  "reconcile all Spark Apps and Clusters.")
          .typeParameterClass(String.class)
          .defaultValue("")
          .build();

  /**
   * Enable to indicate informer errors should stop operator startup. If disabled, operator startup
   * will ignore recoverable errors, caused for example by RBAC issues and will retry periodically.
   */
  public static final ConfigOption<Boolean> TERMINATE_ON_INFORMER_FAILURE_ENABLED =
      ConfigOption.<Boolean>builder()
          .key("spark.kubernetes.operator.informer.terminateOnInformerFailureEnabled")
          .enableDynamicOverride(false)
          .description(
              "Enable to indicate informer errors should stop operator startup. If "
                  + "disabled, operator startup will ignore recoverable errors, "
                  + "caused for example by RBAC issues and will retry "
                  + "periodically.")
          .typeParameterClass(Boolean.class)
          .defaultValue(false)
          .build();

  /** Timeout threshold for operator to sync informer cache in seconds. */
  public static final ConfigOption<Integer> CACHE_SYNC_TIMEOUT_SECONDS =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.informer.cacheSyncTimeoutSeconds")
          .enableDynamicOverride(false)
          .description(
              "Timeout threshold for operator to sync informer cache in seconds.")
          .typeParameterClass(Integer.class)
          .defaultValue(30)
          .build();

  /** Grace period for operator shutdown before reconciliation threads are killed. */
  public static final ConfigOption<Integer> RECONCILER_TERMINATION_TIMEOUT_SECONDS =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.reconciler.terminationTimeoutSeconds")
          .enableDynamicOverride(false)
          .description(
              "Grace period for operator shutdown before reconciliation threads are killed.")
          .typeParameterClass(Integer.class)
          .defaultValue(30)
          .build();

  /**
   * Thread pool size for Spark Operator reconcilers. Unbounded pool would be used if set to
   * non-positive number.
   */
  public static final ConfigOption<Integer> RECONCILER_PARALLELISM =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.reconciler.parallelism")
          .enableDynamicOverride(false)
          .description(
              "Thread pool size for Spark Operator reconcilers. Unbounded pool would be used if "
                  + "set to non-positive number.")
          .typeParameterClass(Integer.class)
          .defaultValue(50)
          .build();

  /**
   * Timeout (in seconds) to for requests made to API server. This applies only to foreground
   * requests.
   */
  public static final ConfigOption<Long> RECONCILER_FOREGROUND_REQUEST_TIMEOUT_SECONDS =
      ConfigOption.<Long>builder()
          .key("spark.kubernetes.operator.reconciler.foregroundRequestTimeoutSeconds")
          .enableDynamicOverride(true)
          .description(
              "Timeout (in seconds) for requests made to API server. This "
                  + "applies only to foreground requests.")
          .typeParameterClass(Long.class)
          .defaultValue(60L)
          .build();

  /**
   * Interval (in seconds, non-negative) to reconcile Spark applications. Note that reconciliation
   * is always expected to be triggered when app spec / status is updated. This interval controls
   * the reconcile behavior of operator reconciliation even when there's no update on
   * SparkApplication, e.g. to determine whether a hanging app needs to be proactively terminated.
   * Thus this is recommended to set to above 2 minutes to avoid unnecessary no-op reconciliation.
   */
  public static final ConfigOption<Long> RECONCILER_INTERVAL_SECONDS =
      ConfigOption.<Long>builder()
          .key("spark.kubernetes.operator.reconciler.intervalSeconds")
          .enableDynamicOverride(true)
          .description(
              "Interval (in seconds, non-negative) to reconcile Spark applications. Note that "
                  + "reconciliation is always expected to be triggered when app spec / status is "
                  + "updated. This interval controls the reconcile behavior of operator "
                  + "reconciliation even when there's no update on SparkApplication, e.g. to "
                  + "determine whether a hanging app needs to be proactively terminated. Thus "
                  + "this is recommended to set to above 2 minutes to avoid unnecessary no-op "
                  + "reconciliation.")
          .typeParameterClass(Long.class)
          .defaultValue(120L)
          .build();

  /**
   * Whether the operator records the number of active and ready executors of an application in
   * {@code status.activeExecutors} and {@code status.readyExecutors}, and the highest executor ID
   * of an application with Dynamic Allocation in {@code status.maxExecutorId}. Turning it off stops
   * the status writes which they cause, and clears them, as before 1.2.0.
   */
  public static final ConfigOption<Boolean> EXECUTOR_COUNTS_ENABLED =
      ConfigOption.<Boolean>builder()
          .key("spark.kubernetes.operator.reconciler.executorCountsEnabled")
          .enableDynamicOverride(true)
          .description(
              "Whether the operator records the number of active and ready executor pods of a "
                  + "Spark application in its status.activeExecutors and status.readyExecutors, "
                  + "and the highest executor ID of an application with Dynamic Allocation in its "
                  + "status.maxExecutorId, which a client such as a batch scheduler can use to "
                  + "size an application, to tell whether its executors have started and to tell "
                  + "its scale-ups apart. Turning it off stops the status writes which they "
                  + "cause, e.g. to reduce the load on the API server and etcd, and clears them, "
                  + "as before 1.2.0. status.executorState is not affected.")
          .typeParameterClass(Boolean.class)
          .defaultValue(true)
          .build();

  /**
   * Whether the operator records the state of each executor in {@code status.executorState}. The
   * executor counts and the highest executor ID are recorded either way, unless {@code
   * executorCountsEnabled} is off, and change less often, since an executor state also changes when
   * the pod of an executor starts running and when it completes or fails, so the executor states
   * are off by default to reduce the status writes of an application.
   */
  public static final ConfigOption<Boolean> EXECUTOR_STATE_ENABLED =
      ConfigOption.<Boolean>builder()
          .key("spark.kubernetes.operator.reconciler.executorStateEnabled")
          .enableDynamicOverride(true)
          .description(
              "Whether the operator records the state of each executor of a Spark "
                  + "application with Dynamic Allocation in its status.executorState. Its "
                  + "status.activeExecutors, status.readyExecutors and status.maxExecutorId, "
                  + "which a scheduler needs, are recorded either way, "
                  + "unless executorCountsEnabled is off. An "
                  + "application without Dynamic Allocation records only its "
                  + "status.activeExecutors and status.readyExecutors. The counts and the "
                  + "ID change when an executor is added, becomes ready, starts being deleted and "
                  + "ends, while an executor state also changes when its pod starts running and "
                  + "when it completes or fails, and every executor state adds to each write, so "
                  + "the executor states are off by default to write the status of an "
                  + "application less often and smaller.")
          .typeParameterClass(Boolean.class)
          .defaultValue(false)
          .build();

  /**
   * The maximum number of executors which the operator records in the {@code status.executorState}
   * of a Spark application. Beyond it, the executors which are gone are evicted first, oldest
   * first, so that a long-running application keeps recording its new executors. It is at most
   * 5000, which a larger or a non-positive value stands for, so that the status cannot outgrow the
   * size limit of a Kubernetes object.
   */
  public static final ConfigOption<Integer> MAX_TRACKED_EXECUTOR_PER_APP =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.reconciler.maxTrackedExecutorPerApp")
          .enableDynamicOverride(true)
          .description(
              "The maximum number of executors which the operator records in the "
                  + "status.executorState of a Spark application, to keep the status within the "
                  + "size limit of a Kubernetes object. Beyond it, the executors which are gone "
                  + "are evicted first, oldest first, and then the newest pending or running "
                  + "executors, with a warning. It is at most 5000, which a larger or a "
                  + "non-positive value stands for.")
          .typeParameterClass(Integer.class)
          .defaultValue(1000)
          .build();

  /**
   * Grace period (in seconds) the operator waits for the pod informer cache to catch up
   * after the driver pod is observed missing, before doing a live API verification. Brief
   * cache lag during pod creation/update event propagation is normal; only sustained absence
   * triggers an apiserver lookup. Set to 0 to verify on every cache miss.
   */
  public static final ConfigOption<Integer> MISSING_DRIVER_GRACE_PERIOD_SECONDS =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.reconciler.missingDriverGracePeriodSeconds")
          .enableDynamicOverride(true)
          .description(
              "Grace period (in seconds) the operator waits for the pod informer cache to "
                  + "catch up after the driver pod is observed missing, before doing a live "
                  + "API verification against the Kubernetes apiserver. This protects healthy "
                  + "applications from being failed when the informer cache is briefly stale "
                  + "(e.g., after a watch reconnect). Set to 0 to verify on every cache miss.")
          .typeParameterClass(Integer.class)
          .defaultValue(60)
          .build();

  /**
   * Requeue interval (in seconds) used to re-check a driver pod that is missing from the informer
   * cache, while waiting for the cache to catch up during the missing-driver grace period. This is
   * specific to the missing-driver flow and is not the operator's default requeue cadence; the
   * steady-state periodic reconcile interval is {@link #RECONCILER_INTERVAL_SECONDS}. Set to 0 to
   * requeue immediately (no delay). Values below 0 are treated as 0.
   */
  public static final ConfigOption<Integer> MISSING_DRIVER_REQUEUE_INTERVAL_SECONDS =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.reconciler.missingDriverRequeueIntervalSeconds")
          .enableDynamicOverride(true)
          .description(
              "Requeue interval (in seconds) used to re-check a driver pod that is missing from "
                  + "the informer cache, while waiting for the cache to catch up during the "
                  + "missing-driver grace period. Specific to the missing-driver flow; this is "
                  + "not the operator's default requeue cadence. The steady-state periodic "
                  + "reconcile interval is spark.kubernetes.operator.reconciler.intervalSeconds. "
                  + "Set to 0 to requeue immediately (no delay); values below 0 are treated as 0.")
          .typeParameterClass(Integer.class)
          .defaultValue(15)
          .build();

  /**
   * Requeue interval (in seconds) at which a resource held by {@code spec.suspend} is reconciled,
   * so that its {@code SuspendHeld} event is republished. A SparkApplication or SparkCluster
   * suspended while running publishes no such event, since its Suspended status says so, and uses
   * this interval only to look at its released resources again. The hold ends only when a user
   * clears {@code spec.suspend}, which arrives as a watch event and reconciles right away, so
   * nothing waits for this interval. It also paces a SparkApplication or SparkCluster which is
   * suspended by a Kueue eviction and whose Workload is deactivated. That hold ends when the
   * Workload is reactivated, which arrives as a watch event as well. It is deliberately much
   * coarser than {@link #RECONCILER_INTERVAL_SECONDS}, since a suspended resource has nothing to
   * observe while each republish costs a read and a write on the API server. Keep it below the
   * {@code --event-ttl} of the API server (one hour by default), or the event expires between
   * repeats and the hold stops being visible, and keep {@link
   * #KUBERNETES_EVENTS_MIN_INTERVAL_SECONDS} within the rest of that TTL, that is at most the TTL
   * minus this interval, or a repeat is dropped and the next one lands after the event expired.
   */
  public static final ConfigOption<Long> SUSPEND_HOLD_REQUEUE_INTERVAL_SECONDS =
      ConfigOption.<Long>builder()
          .key("spark.kubernetes.operator.reconciler.suspendHoldRequeueIntervalSeconds")
          .enableDynamicOverride(true)
          .description(
              "Requeue interval (in seconds) at which a resource held by spec.suspend is "
                  + "reconciled, so that its SuspendHeld event is republished. A SparkApplication "
                  + "or SparkCluster suspended while running publishes no such event, since its "
                  + "Suspended status "
                  + "says so, and uses this interval only to look at its released resources "
                  + "again. The hold ends only "
                  + "when a user clears spec.suspend, which arrives as a watch event and "
                  + "reconciles right away, so nothing waits for this interval. It also paces a "
                  + "SparkApplication or SparkCluster which is suspended by a Kueue eviction and "
                  + "whose Workload is deactivated. That hold ends when the Workload is "
                  + "reactivated, which arrives as a watch event as well. It is "
                  + "deliberately much coarser than "
                  + "spark.kubernetes.operator.reconciler.intervalSeconds, since a suspended "
                  + "resource has nothing to observe while each republish costs a read and a "
                  + "write on the API server. Keep it below the '--event-ttl' of the API server "
                  + "(one hour by default), or the event expires between repeats and the hold "
                  + "stops being visible, and keep "
                  + "'spark.kubernetes.operator.events.minIntervalSeconds' within the rest of "
                  + "that TTL, that is at most the TTL minus this interval, or a repeat is "
                  + "dropped and the next one lands after the event expired.")
          .typeParameterClass(Long.class)
          .defaultValue(1800L)
          .build();

  /**
   * When enabled, operator would trim state transition history when a new attempt starts, keeping
   * previous attempt summary only. It also drops the history of a suspended SparkCluster when it is
   * resumed.
   */
  public static final ConfigOption<Boolean> TRIM_ATTEMPT_STATE_TRANSITION_HISTORY =
      ConfigOption.<Boolean>builder()
          .key("spark.kubernetes.operator.reconciler.trimStateTransitionHistoryEnabled")
          .enableDynamicOverride(true)
          .description(
              "When enabled, operator would trim state transition history when a "
                  + "new attempt starts, keeping previous attempt summary only. It also drops "
                  + "the history of a suspended SparkCluster when it is resumed.")
          .typeParameterClass(Boolean.class)
          .defaultValue(true)
          .build();

  /**
   * When enabled, operator would publish Kubernetes Event objects into the namespace of the Spark
   * resource they describe, making them visible to users of that namespace via 'kubectl describe'
   * and 'kubectl get events'.
   */
  public static final ConfigOption<Boolean> KUBERNETES_EVENTS_ENABLED =
      ConfigOption.<Boolean>builder()
          .key("spark.kubernetes.operator.events.enabled")
          .enableDynamicOverride(true)
          .description(
              "When enabled, operator would publish Kubernetes Event objects into the namespace "
                  + "of the Spark resource they describe, making them visible to users of that "
                  + "namespace via 'kubectl describe' and 'kubectl get events'. Events are "
                  + "published when a resource transitions into a new state, as Warning for "
                  + "failure states and Normal for most other states, and on other occasions, "
                  + "e.g. when an operation on a resource fails, or while a resource is held by "
                  + "spec.suspend or Kueue. See the 'Kubernetes Events' section of "
                  + "docs/configuration.md for all reasons and the required RBAC permissions. "
                  + "These are Event resources in the core "
                  + "API group, unrelated to the internal events that trigger reconciliation. "
                  + "If false, operator would publish no event. To skip only some reasons, use "
                  + "'spark.kubernetes.operator.events.excludedReasons' instead.")
          .typeParameterClass(Boolean.class)
          .defaultValue(true)
          .build();

  /**
   * Comma-separated list of Java regular expressions of Kubernetes Event reasons that operator
   * would not publish even when events are enabled.
   */
  public static final ConfigOption<String> KUBERNETES_EVENTS_EXCLUDED_REASONS =
      ConfigOption.<String>builder()
          .key("spark.kubernetes.operator.events.excludedReasons")
          .enableDynamicOverride(true)
          .description(
              "Comma-separated list of Java regular expressions of Kubernetes Event reasons "
                  + "that operator would not publish even when "
                  + "'spark.kubernetes.operator.events.enabled' is true, e.g. "
                  + "'RunningHealthy,RunningWithPartialCapacity' or 'Running.*'. Each expression "
                  + "must match the whole reason and is case-sensitive. An invalid expression "
                  + "matches only the reason identical to it. If empty, operator would publish "
                  + "events of all reasons.")
          .typeParameterClass(String.class)
          .defaultValue("")
          .build();

  /**
   * Minimum interval (in seconds) between two Kubernetes Events with the same reason and the same
   * message on the same Spark resource.
   */
  public static final ConfigOption<Long> KUBERNETES_EVENTS_MIN_INTERVAL_SECONDS =
      ConfigOption.<Long>builder()
          .key("spark.kubernetes.operator.events.minIntervalSeconds")
          .enableDynamicOverride(true)
          .description(
              "Minimum interval (in seconds) between two Kubernetes Events with the same reason "
                  + "and the same message on the same Spark resource. The first event of a reason "
                  + "on a resource is always published right away, only a repeat that says "
                  + "exactly what the last one said is dropped. Such a repeat only bumps the "
                  + "'count' of the one Event object, so it carries no information while it "
                  + "still costs a read and a write on the API server. A repeat whose message "
                  + "differs, for instance because it embeds the cause of a failure, is always "
                  + "published, since the operator rewrites the message of the existing Event. "
                  + "An event is only published when a reconciliation emits it, so the effective "
                  + "period is this interval rounded up to the next repeat. Keep this interval "
                  + "plus the interval at which the repeats are emitted within the '--event-ttl' "
                  + "of the API server (one hour by default), or a repeat lands after the "
                  + "previous event expired and the hold stops being visible. The repeats are "
                  + "emitted every "
                  + "'spark.kubernetes.operator.reconciler.suspendHoldRequeueIntervalSeconds' for "
                  + "SuspendHeld and every 'spark.kubernetes.operator.reconciler.intervalSeconds' "
                  + "for KueueAdmissionPending, so with the defaults this option may be at most "
                  + "1800 and 3480 seconds respectively. Unlike "
                  + "'spark.kubernetes.operator.events.excludedReasons', which blocks a reason "
                  + "entirely, this only limits how often it is published. If zero or negative, "
                  + "operator would publish every event.")
          .typeParameterClass(Long.class)
          .defaultValue(300L)
          .build();

  /** Comma-separated names of SparkAppStatusListener class implementations */
  public static final ConfigOption<String> SPARK_APP_STATUS_LISTENER_CLASS_NAMES =
      ConfigOption.<String>builder()
          .key("spark.kubernetes.operator.reconciler.appStatusListenerClassNames")
          .enableDynamicOverride(false)
          .description("Comma-separated names of SparkAppStatusListener class implementations")
          .typeParameterClass(String.class)
          .defaultValue("")
          .build();

  /** Comma-separated names of SparkClusterStatusListener class implementations */
  public static final ConfigOption<String> SPARK_CLUSTER_STATUS_LISTENER_CLASS_NAMES =
      ConfigOption.<String>builder()
          .key("spark.kubernetes.operator.reconciler.clusterStatusListenerClassNames")
          .enableDynamicOverride(false)
          .description("Comma-separated names of SparkClusterStatusListener class implementations")
          .typeParameterClass(String.class)
          .defaultValue("")
          .build();

  /**
   * When enabled, operator would load config property overrides dynamically at runtime. The source
   * of the overrides is controlled by spark.kubernetes.operator.dynamicConfig.source.
   */
  public static final ConfigOption<Boolean> DYNAMIC_CONFIG_ENABLED =
      ConfigOption.<Boolean>builder()
          .key("spark.kubernetes.operator.dynamicConfig.enabled")
          .enableDynamicOverride(false)
          .description(
              "When enabled, operator would load config property overrides dynamically at "
                  + "runtime. The source of the overrides is controlled by "
                  + "spark.kubernetes.operator.dynamicConfig.source.")
          .typeParameterClass(Boolean.class)
          .defaultValue(false)
          .build();

  /** Source of dynamic config overrides: {@code configMap} (informer) or {@code file} (mount). */
  public static final ConfigOption<String> DYNAMIC_CONFIG_SOURCE =
      ConfigOption.<String>builder()
          .key("spark.kubernetes.operator.dynamicConfig.source")
          .enableDynamicOverride(false)
          .description(
              "Source of dynamic config overrides when "
                  + "spark.kubernetes.operator.dynamicConfig.enabled is true. Supported values: "
                  + "'configMap' (default) watches a ConfigMap via a Kubernetes informer and "
                  + "requires RBAC to read ConfigMaps; 'file' periodically reloads a properties "
                  + "file mounted from a ConfigMap and requires no extra RBAC.")
          .typeParameterClass(String.class)
          .defaultValue("configMap")
          .build();

  /** The selector str applied to dynamic config map (used by the {@code configMap} source). */
  public static final ConfigOption<String> DYNAMIC_CONFIG_SELECTOR =
      ConfigOption.<String>builder()
          .key("spark.kubernetes.operator.dynamicConfig.selector")
          .enableDynamicOverride(false)
          .description(
              "The selector str applied to dynamic config map. Used by the 'configMap' source.")
          .typeParameterClass(String.class)
          .defaultValue(Utils.labelsAsStr(Utils.defaultOperatorConfigLabels()))
          .build();

  /** Path of the properties file that holds dynamic config overrides. */
  public static final ConfigOption<String> DYNAMIC_CONFIG_FILE_PATH =
      ConfigOption.<String>builder()
          .key("spark.kubernetes.operator.dynamicConfig.filePath")
          .enableDynamicOverride(false)
          .description(
              "Path of the properties file holding dynamic configuration overrides. Used by the "
                  + "'file' source, typically populated by mounting a ConfigMap as a volume.")
          .typeParameterClass(String.class)
          .defaultValue("/opt/spark-operator/dynamic-conf/spark-operator-dynamic.properties")
          .build();

  /** Interval at which the dynamic config file is re-read (used by the {@code file} source). */
  public static final ConfigOption<Long> DYNAMIC_CONFIG_RELOAD_INTERVAL_SECONDS =
      ConfigOption.<Long>builder()
          .key("spark.kubernetes.operator.dynamicConfig.reloadIntervalSeconds")
          .enableDynamicOverride(false)
          .description(
              "Interval (in seconds) at which the dynamic config file is re-read. Used by the "
                  + "'file' source.")
          .typeParameterClass(Long.class)
          .defaultValue(60L)
          .build();

  /**
   * Parallelism for dynamic config reconciler. Unbounded pool would be used if set to non-positive
   * number.
   */
  public static final ConfigOption<Integer> DYNAMIC_CONFIG_RECONCILER_PARALLELISM =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.dynamicConfig.reconcilerParallelism")
          .enableDynamicOverride(false)
          .description(
              "Parallelism for dynamic config reconciler. Unbounded pool would be used "
                  + "if set to non-positive number.")
          .typeParameterClass(Integer.class)
          .defaultValue(1)
          .build();

  /** Operator rate limiter refresh period(in seconds) for each resource. */
  public static final ConfigOption<Integer> RECONCILER_RATE_LIMITER_REFRESH_PERIOD_SECONDS =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.reconciler.rateLimiter.refreshPeriodSeconds")
          .enableDynamicOverride(false)
          .description("Operator rate limiter refresh period(in seconds) for each resource.")
          .typeParameterClass(Integer.class)
          .defaultValue(15)
          .build();

  /**
   * Max number of reconcile loops triggered within the rate limiter refresh period for each
   * resource. Setting the limit to non-positive disables the limiter.
   */
  public static final ConfigOption<Integer> RECONCILER_RATE_LIMITER_MAX_LOOP_FOR_PERIOD =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.reconciler.rateLimiter.maxLoopForPeriod")
          .enableDynamicOverride(false)
          .description(
              "Max number of reconcile loops triggered within the rate limiter refresh "
                  + "period for each resource. Setting the limit <= 0 disables the "
                  + "limiter.")
          .typeParameterClass(Integer.class)
          .defaultValue(5)
          .build();

  /** Initial interval(in seconds) of retries on unhandled controller errors. */
  public static final ConfigOption<Integer> RECONCILER_RETRY_INITIAL_INTERVAL_SECONDS =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.reconciler.retry.initialIntervalSeconds")
          .enableDynamicOverride(false)
          .description("Initial interval(in seconds) of retries on unhandled controller errors.")
          .typeParameterClass(Integer.class)
          .defaultValue(5)
          .build();

  /**
   * Interval multiplier of retries on unhandled controller errors. Setting this to 1 for linear
   * retry.
   */
  public static final ConfigOption<Double> RECONCILER_RETRY_INTERVAL_MULTIPLIER =
      ConfigOption.<Double>builder()
          .key("spark.kubernetes.operator.reconciler.retry.intervalMultiplier")
          .enableDynamicOverride(false)
          .description(
              "Interval multiplier of retries on unhandled controller errors. Setting "
                  + "this to 1 for linear retry.")
          .typeParameterClass(Double.class)
          .defaultValue(1.5)
          .build();

  /**
   * Max interval(in seconds) of retries on unhandled controller errors. Set to non-positive for
   * unlimited.
   */
  public static final ConfigOption<Integer> RECONCILER_RETRY_MAX_INTERVAL_SECONDS =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.reconciler.retry.maxIntervalSeconds")
          .enableDynamicOverride(false)
          .description(
              "Max interval(in seconds) of retries on unhandled controller errors. "
                  + "Set to non-positive for unlimited.")
          .typeParameterClass(Integer.class)
          .defaultValue(-1)
          .build();

  /**
   * Max attempts of retries on unhandled controller errors. Setting this to non-positive value
   * means no retry.
   */
  public static final ConfigOption<Integer> API_RETRY_MAX_ATTEMPTS =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.api.retryMaxAttempts")
          .enableDynamicOverride(false)
          .description(
              "Max attempts of retries on unhandled controller errors. Setting this to "
                  + "non-positive value means no retry.")
          .typeParameterClass(Integer.class)
          .defaultValue(15)
          .build();

  /**
   * Default time (in seconds) to wait till next request. This would be used if server does not set
   * Retry-After in response. Setting this to non-positive number means immediate retry.
   */
  public static final ConfigOption<Long> API_RETRY_ATTEMPT_AFTER_SECONDS =
      ConfigOption.<Long>builder()
          .key("spark.kubernetes.operator.api.retryAttemptAfterSeconds")
          .enableDynamicOverride(false)
          .description(
              "Default time (in seconds) to wait till next request. This would be used if "
                  + "server does not set Retry-After in response. Setting this to non-positive "
                  + "number means immediate retry.")
          .typeParameterClass(Long.class)
          .defaultValue(1L)
          .build();

  /**
   * Maximal number of retry attempts of requests to k8s server for resource status update. This
   * would be performed on top of k8s client spark.kubernetes.operator.retry.maxAttempts to overcome
   * potential conflicting update on the same SparkApplication. This should be positive number.
   */
  public static final ConfigOption<Long> API_STATUS_PATCH_MAX_ATTEMPTS =
      ConfigOption.<Long>builder()
          .key("spark.kubernetes.operator.api.statusPatchMaxAttempts")
          .enableDynamicOverride(false)
          .description(
              "Maximal number of retry attempts of requests to k8s server for resource "
                  + "status update. This would be performed on top of k8s client "
                  + "spark.kubernetes.operator.retry.maxAttempts to overcome potential "
                  + "conflicting update on the same SparkApplication. This should be positive "
                  + "number.")
          .typeParameterClass(Long.class)
          .defaultValue(3L)
          .build();

  /**
   * Maximal number of retry attempts of requesting secondary resource for Spark application. This
   * would be performed on top of k8s client spark.kubernetes.operator.retry.maxAttempts to overcome
   * potential conflicting reconcile on the same SparkApplication, as well as transient API server
   * errors and requests the API server never answered. Exponential backoff with jitter is applied
   * before retrying whenever the API server response carries a Retry-After hint, on 409 (Conflict)
   * and 429 (Too Many Requests) responses, and on a request that went unanswered, which carries no
   * response status and so can never supply a Retry-After hint. The remaining retryable errors
   * (408/500/502/503/504) are retried immediately. This should be positive number
   */
  public static final ConfigOption<Long> API_SECONDARY_RESOURCE_CREATE_MAX_ATTEMPTS =
      ConfigOption.<Long>builder()
          .key("spark.kubernetes.operator.api.secondaryResourceCreateMaxAttempts")
          .enableDynamicOverride(false)
          .description(
              "Maximal number of retry attempts of requesting secondary resource for Spark "
                  + "application. This would be performed on top of k8s client "
                  + "spark.kubernetes.operator.retry.maxAttempts to overcome potential "
                  + "conflicting reconcile on the same SparkApplication, as well as API "
                  + "server errors (408/500/502/503/504) and requests the API server never "
                  + "answered. Exponential backoff with jitter is applied before retrying "
                  + "whenever the API server response carries a Retry-After hint, on 409 "
                  + "(Conflict) and 429 (Too Many Requests) responses, and on a request that "
                  + "went unanswered, which carries no response status and so can never supply "
                  + "a Retry-After hint. The remaining retryable errors are retried "
                  + "immediately. This should be positive number.")
          .typeParameterClass(Long.class)
          .defaultValue(3L)
          .build();

  /**
   * When enabled, the josdk metrics will be added in metrics source and configured for operator.
   */
  public static final ConfigOption<Boolean> JOSDK_METRICS_ENABLED =
      ConfigOption.<Boolean>builder()
          .key("spark.kubernetes.operator.metrics.josdkMetricsEnabled")
          .enableDynamicOverride(false)
          .description(
              "When enabled, the josdk metrics will be added in metrics source and "
                  + "configured for operator.")
          .typeParameterClass(Boolean.class)
          .defaultValue(true)
          .build();

  /**
   * Enable KubernetesClient metrics for measuring the HTTP traffic to the Kubernetes API Server.
   * Since the metrics is collected via interceptors, can be disabled when opt in customized
   * interceptors.
   */
  public static final ConfigOption<Boolean> KUBERNETES_CLIENT_METRICS_ENABLED =
      ConfigOption.<Boolean>builder()
          .key("spark.kubernetes.operator.metrics.clientMetricsEnabled")
          .enableDynamicOverride(false)
          .description(
              "Enable KubernetesClient metrics for measuring the HTTP traffic to "
                  + "the Kubernetes API Server. Since the metrics is collected "
                  + "via interceptors, can be disabled when opt in "
                  + "customized interceptors.")
          .typeParameterClass(Boolean.class)
          .defaultValue(true)
          .build();

  /**
   * When enabled, additional metrics group by http response code group(1xx, 2xx, 3xx, 4xx, 5xx)
   * received from API server will be added.
   */
  public static final ConfigOption<Boolean>
      KUBERNETES_CLIENT_METRICS_GROUP_BY_RESPONSE_CODE_GROUP_ENABLED =
          ConfigOption.<Boolean>builder()
              .key("spark.kubernetes.operator.metrics.clientMetricsGroupByResponseCodeEnabled")
              .enableDynamicOverride(false)
              .description(
                  "When enabled, additional metrics group by http response code group(1xx, "
                      + "2xx, 3xx, 4xx, 5xx) received from API server will be added. Users "
                      + "can disable it when their monitoring system can combine lower level "
                      + "kubernetes.client.http.response.<3-digit-response-code> metrics.")
              .typeParameterClass(Boolean.class)
              .defaultValue(true)
              .build();

  /** The path used for checking metrics */
  public static final ConfigOption<String> OPERATOR_METRICS_PATH =
      ConfigOption.<String>builder()
          .key("spark.kubernetes.operator.metrics.path")
          .enableDynamicOverride(false)
          .description("The path used for checking metrics")
          .typeParameterClass(String.class)
          .defaultValue("/prometheus")
          .build();

  /** The port used for checking metrics */
  public static final ConfigOption<Integer> OPERATOR_METRICS_PORT =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.metrics.port")
          .enableDynamicOverride(false)
          .description("The port used for checking metrics")
          .typeParameterClass(Integer.class)
          .defaultValue(19090)
          .build();

  /** Whether or not to enable text-based format for Prometheus 2.0. */
  public static final ConfigOption<Boolean> PROMETHEUS_TEXT_BASED_FORMAT_ENABLED =
      ConfigOption.<Boolean>builder()
          .key("spark.kubernetes.operator.metrics.prometheusTextBasedFormatEnabled")
          .enableDynamicOverride(false)
          .description(
              "Whether or not to enable text-based format for Prometheus 2.0, as "
                  + "recommended by "
                  + "https://prometheus.io/docs/instrumenting/exposition_formats/#text-based-format")
          .typeParameterClass(Boolean.class)
          .defaultValue(true)
          .build();

  /** Whether or not to enable automatic name sanitizing for all metrics. */
  public static final ConfigOption<Boolean> SANITIZE_PROMETHEUS_METRICS_NAME_ENABLED =
      ConfigOption.<Boolean>builder()
          .key("spark.kubernetes.operator.metrics.sanitizePrometheusMetricsNameEnabled")
          .enableDynamicOverride(false)
          .description(
              "Whether or not to enable automatic name sanitizing for all metrics based on "
                  + "best-practice guide from Prometheus "
                  + "https://prometheus.io/docs/practices/naming/")
          .typeParameterClass(Boolean.class)
          .defaultValue(true)
          .build();

  /** The port used for health/readiness check probe status. */
  public static final ConfigOption<Integer> OPERATOR_PROBE_PORT =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.health.probePort")
          .enableDynamicOverride(false)
          .description("The port used for health/readiness check probe status.")
          .typeParameterClass(Integer.class)
          .defaultValue(19091)
          .build();

  /** Size of executor service in Sentinel Managers to check the health of sentinel resources. */
  public static final ConfigOption<Integer> SENTINEL_EXECUTOR_SERVICE_POOL_SIZE =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.health.sentinelExecutorPoolSize")
          .typeParameterClass(Integer.class)
          .description(
              "Size of executor service in Sentinel Managers to check the health "
                  + "of sentinel resources.")
          .defaultValue(3)
          .enableDynamicOverride(false)
          .build();

  /** Allowed max time(seconds) between spec update and reconciliation for sentinel resources. */
  public static final ConfigOption<Integer> SENTINEL_RESOURCE_RECONCILIATION_DELAY =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.health.sentinelResourceReconciliationDelaySeconds")
          .enableDynamicOverride(true)
          .description(
              "Allowed max time(seconds) between spec update and reconciliation "
                  + "for sentinel resources.")
          .typeParameterClass(Integer.class)
          .defaultValue(60)
          .build();

  /**
   * When enabled, the operator queues a resource labeled with a Kueue queue name through a Kueue
   * Workload, and watches the Workloads so that an admission starts the queued resource right
   * away. The operator needs RBAC access to Kueue Workloads and Kueue must be installed, otherwise
   * the informer stays unhealthy and so does the operator. When disabled, the operator ignores the
   * queue name label and does not access Kueue at all.
   */
  public static final ConfigOption<Boolean> KUEUE_ENABLED =
      ConfigOption.<Boolean>builder()
          .key("spark.kubernetes.operator.kueue.enabled")
          .enableDynamicOverride(false)
          .description(
              "When enabled, operator queues SparkApplication and SparkCluster labeled with "
                  + "kueue.x-k8s.io/queue-name through Kueue Workloads, and watches the "
                  + "Workloads so that an admission starts the queued resource right away. "
                  + "Requires Kueue to be installed and the operator to have RBAC access to "
                  + "Kueue Workloads. When disabled, operator ignores the label and does not "
                  + "access Kueue at all.")
          .typeParameterClass(Boolean.class)
          .defaultValue(false)
          .build();

  /**
   * Enable leader election for the operator to allow running standby instances. When this is
   * disabled, only one operator instance is expected to be up and running at any time (replica = 1)
   * to avoid race condition.
   */
  public static final ConfigOption<Boolean> LEADER_ELECTION_ENABLED =
      ConfigOption.<Boolean>builder()
          .key("spark.kubernetes.operator.leaderElection.enabled")
          .enableDynamicOverride(false)
          .description(
              "Enable leader election for the operator to allow running standby instances. When "
                  + "this is disabled, only one operator instance is expected to be up and "
                  + "running at any time (replica = 1) to avoid race condition.")
          .typeParameterClass(Boolean.class)
          .defaultValue(false)
          .build();

  /** Leader election lease name, must be unique for leases in the same namespace. */
  public static final ConfigOption<String> LEADER_ELECTION_LEASE_NAME =
      ConfigOption.<String>builder()
          .key("spark.kubernetes.operator.leaderElection.leaseName")
          .enableDynamicOverride(false)
          .description(
              "Leader election lease name, must be unique for leases in the same namespace.")
          .typeParameterClass(String.class)
          .defaultValue("spark-operator-lease")
          .build();

  /** Leader election lease duration in seconds, non-negative. */
  public static final ConfigOption<Integer> LEADER_ELECTION_LEASE_DURATION_SECONDS =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.leaderElection.leaseDurationSeconds")
          .enableDynamicOverride(false)
          .description("Leader election lease duration in seconds, non-negative.")
          .typeParameterClass(Integer.class)
          .defaultValue(180)
          .build();

  /**
   * Leader election renew deadline in seconds, non-negative. This needs to be smaller than the
   * lease duration to allow current leader renew the lease before lease expires.
   */
  public static final ConfigOption<Integer> LEADER_ELECTION_RENEW_DEADLINE_SECONDS =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.leaderElection.renewDeadlineSeconds")
          .enableDynamicOverride(false)
          .description(
              "Leader election renew deadline in seconds, non-negative. This needs to be "
                  + "smaller than the lease duration to allow current leader renew the lease "
                  + "before lease expires.")
          .typeParameterClass(Integer.class)
          .defaultValue(120)
          .build();

  /** Leader election retry period in seconds, non-negative. */
  public static final ConfigOption<Integer> LEADER_ELECTION_RETRY_PERIOD_SECONDS =
      ConfigOption.<Integer>builder()
          .key("spark.kubernetes.operator.leaderElection.retryPeriodSeconds")
          .enableDynamicOverride(false)
          .description("Leader election retry period in seconds, non-negative.")
          .typeParameterClass(Integer.class)
          .defaultValue(5)
          .build();

  /**
   * Initial backoff (in milliseconds) between retries when creating secondary resources. Backoff
   * is applied whenever the API server response carries a Retry-After hint, on 409 (Conflict) and
   * 429 (Too Many Requests) responses, and on a request the API server never answered, which
   * carries no response status and so can never supply a Retry-After hint.
   */
  public static final ConfigOption<Long> API_SECONDARY_RESOURCE_CREATE_INITIAL_BACKOFF_MILLIS =
      ConfigOption.<Long>builder()
          .key("spark.kubernetes.operator.api.secondaryResourceCreateInitialBackoffMillis")
          .enableDynamicOverride(false)
          .description(
              "Initial backoff (in milliseconds) between retries "
                  + "when creating secondary resources for Spark application. "
                  + "Backoff is applied whenever the API server response carries a "
                  + "Retry-After hint, on 409 (Conflict) and 429 (Too Many Requests) "
                  + "responses, and on a request the API server never answered, which "
                  + "carries no response status and so can never supply a Retry-After hint.")
          .typeParameterClass(Long.class)
          .defaultValue(1000L)
          .build();

  /** Maximum backoff (in milliseconds) between retries when creating secondary resources. */
  public static final ConfigOption<Long> API_SECONDARY_RESOURCE_CREATE_MAX_BACKOFF_MILLIS =
      ConfigOption.<Long>builder()
          .key("spark.kubernetes.operator.api.secondaryResourceCreateMaxBackoffMillis")
          .enableDynamicOverride(false)
          .description(
              "Maximum backoff (in milliseconds) between retries when creating "
                  + "secondary resources for Spark application.")
          .typeParameterClass(Long.class)
          .defaultValue(40000L)
          .build();

  /** Backoff multiplier applied to each retry interval when creating secondary resources. */
  public static final ConfigOption<Double> API_SECONDARY_RESOURCE_CREATE_BACKOFF_MULTIPLIER =
      ConfigOption.<Double>builder()
          .key("spark.kubernetes.operator.api.secondaryResourceCreateBackoffMultiplier")
          .enableDynamicOverride(false)
          .description(
              "Backoff multiplier applied to each retry interval when creating "
                  + "secondary resources for Spark application.")
          .typeParameterClass(Double.class)
          .defaultValue(2.0)
          .build();

  /**
   * Jitter (in milliseconds) added to backoff delay between retries when creating secondary
   * resources.
   */
  public static final ConfigOption<Long> API_SECONDARY_RESOURCE_CREATE_BACKOFF_JITTER_MILLIS =
      ConfigOption.<Long>builder()
          .key("spark.kubernetes.operator.api.secondaryResourceCreateBackoffJitterMillis")
          .enableDynamicOverride(false)
          .description(
              "Jitter (in milliseconds) added to backoff delay between retries when "
                  + "creating secondary resources for Spark application.")
          .typeParameterClass(Long.class)
          .defaultValue(500L)
          .build();

  private SparkOperatorConf() {}

  /**
   * Returns the LeaderElectionConfiguration based on the configured options.
   *
   * @return A LeaderElectionConfiguration object.
   */
  public static LeaderElectionConfiguration getLeaderElectionConfig() {
    return new LeaderElectionConfiguration(
        LEADER_ELECTION_LEASE_NAME.getValue(),
        OPERATOR_NAMESPACE.getValue(),
        Duration.ofSeconds(ensurePositiveIntFor(LEADER_ELECTION_LEASE_DURATION_SECONDS)),
        Duration.ofSeconds(ensurePositiveIntFor(LEADER_ELECTION_RENEW_DEADLINE_SECONDS)),
        Duration.ofSeconds(ensurePositiveIntFor(LEADER_ELECTION_RETRY_PERIOD_SECONDS)));
  }

  /**
   * Returns a GenericRetry object configured with the operator's retry settings.
   *
   * @return A GenericRetry object.
   */
  public static GenericRetry getOperatorRetry() {
    GenericRetry genericRetry =
        new GenericRetry()
            .setMaxAttempts(ensureNonNegativeIntFor(API_RETRY_MAX_ATTEMPTS))
            .setInitialInterval(
                Duration.ofSeconds(
                        ensureNonNegativeIntFor(RECONCILER_RETRY_INITIAL_INTERVAL_SECONDS))
                    .toMillis())
            .setIntervalMultiplier(RECONCILER_RETRY_INTERVAL_MULTIPLIER.getValue());
    if (RECONCILER_RETRY_MAX_INTERVAL_SECONDS.getValue() > 0) {
      genericRetry.setMaxInterval(
          Duration.ofSeconds(RECONCILER_RETRY_MAX_INTERVAL_SECONDS.getValue()).toMillis());
    } else {
      genericRetry.withoutMaxInterval();
      log.info("Reconciler retry policy is configured with unlimited max interval");
    }
    return genericRetry;
  }

  /**
   * Returns a RateLimiter configured with the operator's rate limiting settings.
   *
   * @return A RateLimiter object.
   */
  public static RateLimiter<?> getOperatorRateLimiter() {
    return new LinearRateLimiter(
        Duration.ofSeconds(ensureNonNegativeIntFor(RECONCILER_RATE_LIMITER_REFRESH_PERIOD_SECONDS)),
        ensureNonNegativeIntFor(RECONCILER_RATE_LIMITER_MAX_LOOP_FOR_PERIOD));
  }

  /**
   * Returns the dynamic config file reload interval (in seconds) for the {@code file} source,
   * ensuring the configured value is positive. A non-positive value would be rejected by the
   * scheduler; the option's default is used instead in that case.
   *
   * @return The validated, positive reload interval in seconds.
   */
  public static long getDynamicConfigReloadIntervalSeconds() {
    return ensurePositiveLongFor(DYNAMIC_CONFIG_RELOAD_INTERVAL_SECONDS);
  }

  /**
   * Ensures that the integer value of a ConfigOption is non-negative.
   *
   * @param configOption The ConfigOption to check.
   * @return The non-negative integer value.
   */
  private static int ensureNonNegativeIntFor(ConfigOption<Integer> configOption) {
    return ensureValid(configOption.getValue(), configOption.getDescription(), 0, 0);
  }

  /**
   * Ensures that the integer value of a ConfigOption is positive.
   *
   * @param configOption The ConfigOption to check.
   * @return The positive integer value.
   */
  private static int ensurePositiveIntFor(ConfigOption<Integer> configOption) {
    return ensureValid(configOption.getValue(), configOption.getDescription(), 1, 1);
  }

  /**
   * Ensures that the long value of a ConfigOption is positive, falling back to the option's
   * default value when the configured value is non-positive.
   *
   * @param configOption The ConfigOption to check.
   * @return The positive long value, or the option's default if the configured value is invalid.
   */
  private static long ensurePositiveLongFor(ConfigOption<Long> configOption) {
    return ensureValid(
        configOption.getValue(), configOption.getDescription(), 1L, configOption.getDefaultValue());
  }

  /**
   * Ensures that a given integer value is within a valid range.
   *
   * @param value The value to validate.
   * @param description A description of the value for logging purposes.
   * @param minValue The minimum allowed value (inclusive).
   * @param defaultValue The default value to use if the provided value is invalid.
   * @return The validated value, or the default value if invalid.
   */
  private static int ensureValid(int value, String description, int minValue, int defaultValue) {
    if (value < minValue) {
      if (defaultValue < minValue) {
        throw new IllegalArgumentException(
            "Default value for " + description + " must be greater than " + minValue);
      }
      log.warn(
          "Requested {} should be greater than {}. Requested: {}, using {} (default) instead",
          description,
          minValue,
          value,
          defaultValue);
      return defaultValue;
    }
    return value;
  }

  /**
   * Ensures that a given long value is within a valid range.
   *
   * @param value The value to validate.
   * @param description A description of the value for logging purposes.
   * @param minValue The minimum allowed value (inclusive).
   * @param defaultValue The default value to use if the provided value is invalid.
   * @return The validated value, or the default value if invalid.
   */
  private static long ensureValid(
      long value, String description, long minValue, long defaultValue) {
    if (value < minValue) {
      if (defaultValue < minValue) {
        throw new IllegalArgumentException(
            "Default value for " + description + " must be greater than " + minValue);
      }
      log.warn(
          "Requested {} should be greater than {}. Requested: {}, using {} (default) instead",
          description,
          minValue,
          value,
          defaultValue);
      return defaultValue;
    }
    return value;
  }

  /**
   * Forces static initialization of this class so that every {@link ConfigOption} declared here
   * has registered itself with {@link ConfigOption}'s registry.
   *
   * <p>{@link ConfigOption#dynamicOverrideEnabledKeys()} only reflects options that have already
   * been constructed, and the options are {@code static final} fields that register lazily on
   * class init. Invoking this method (an active use of the class) guarantees the allow-list is
   * complete before dynamic config is refreshed, independent of operator boot ordering — see
   * {@link SparkOperatorConfManager#refresh(java.util.Map)}. This method is intentionally a no-op;
   * the side effect is triggering class initialization.
   */
  public static void ensureOptionsRegistered() {
    // No-op: the mere invocation triggers this class's static initializer.
  }
}
