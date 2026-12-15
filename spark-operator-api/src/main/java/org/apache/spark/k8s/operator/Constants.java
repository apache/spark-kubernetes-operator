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

package org.apache.spark.k8s.operator;

/**
 * Constants used in the Spark Kubernetes Operator.
 *
 * @since 0.1.0
 */
@SuppressWarnings("PMD.DataClass")
public final class Constants {
  /** The API group for Spark K8s Operator CRD resources. */
  public static final String API_GROUP = "spark.apache.org";

  /** The API version for Spark K8s Operator CRD resources. */
  public static final String API_VERSION = "v1";

  /** The label for the Spark Application name. */
  public static final String LABEL_SPARK_APPLICATION_NAME = "spark.operator/spark-app-name";

  /** The label for the Spark Cluster name. */
  public static final String LABEL_SPARK_CLUSTER_NAME = "spark.operator/spark-cluster-name";

  /** The label for the Spark Operator name. */
  public static final String LABEL_SPARK_OPERATOR_NAME = "spark.operator/name";

  /** The label for a sentinel resource. */
  public static final String LABEL_SENTINEL_RESOURCE = "spark.operator/sentinel";

  /** The label for the Kueue queue name. */
  public static final String LABEL_QUEUE_NAME = "kueue.x-k8s.io/queue-name";

  /** The label for the Kueue WorkloadPriorityClass name. */
  public static final String LABEL_WORKLOAD_PRIORITY_CLASS = "kueue.x-k8s.io/priority-class";

  /**
   * The annotation which lets Kueue queue a SparkApplication with dynamic allocation by reserving
   * the quota of `spark.dynamicAllocation.maxExecutors` executors, if set to `true`.
   */
  public static final String ANNOTATION_KUEUE_RESERVE_MAX_EXECUTORS =
      "spark.operator/kueue-reserve-max-executors";

  /**
   * The annotation which pins every attempt of a SparkApplication to the given topology zone,
   * whether or not `spark.kubernetes.operator.zonePinning.zones` is set. It is ignored for a
   * SparkApplication queued through Kueue, which decides the placement of a queued application.
   */
  public static final String ANNOTATION_ZONE = "spark.operator/zone";

  /** The API group for Kueue resources. */
  public static final String KUEUE_API_GROUP = "kueue.x-k8s.io";

  /** The API version for Kueue resources. */
  public static final String KUEUE_API_VERSION = "v1beta2";

  /** The CRD name for Kueue Workload. */
  public static final String KUEUE_WORKLOAD_CRD_NAME = "workloads.kueue.x-k8s.io";

  /** The label for the resource name. */
  public static final String LABEL_RESOURCE_NAME = "app.kubernetes.io/name";

  /** The label for the component name. */
  public static final String LABEL_COMPONENT_NAME = "app.kubernetes.io/component";

  /** The label for the Spark role name. */
  public static final String LABEL_SPARK_ROLE_NAME = "spark-role";

  /** The value for the Spark driver role label. */
  public static final String LABEL_SPARK_ROLE_DRIVER_VALUE = "driver";

  /** The value for the Spark executor role label. */
  public static final String LABEL_SPARK_ROLE_EXECUTOR_VALUE = "executor";

  /** The value for the Spark cluster role label. */
  public static final String LABEL_SPARK_ROLE_CLUSTER_VALUE = "cluster";

  /** The value for the Spark master role label. */
  public static final String LABEL_SPARK_ROLE_MASTER_VALUE = "master";

  /** The value for the Spark worker role label. */
  public static final String LABEL_SPARK_ROLE_WORKER_VALUE = "worker";

  /** The label for the Spark version. */
  public static final String LABEL_SPARK_VERSION_NAME = "spark-version";

  /** A dummy field for sentinel resources. */
  public static final String SENTINEL_RESOURCE_DUMMY_FIELD = "sentinel.dummy.number";

  /** The property key for the driver Spark container name. */
  public static final String DRIVER_SPARK_CONTAINER_PROP_KEY =
      "spark.kubernetes.driver.podTemplateContainerName";

  /** The property key for the executor Spark container name. */
  public static final String EXECUTOR_SPARK_CONTAINER_PROP_KEY =
      "spark.kubernetes.executor.podTemplateContainerName";

  /** The property key for the driver Spark pod template file. */
  public static final String DRIVER_SPARK_TEMPLATE_FILE_PROP_KEY =
      "spark.kubernetes.driver.podTemplateFile";

  /** The property key for the executor Spark pod template file. */
  public static final String EXECUTOR_SPARK_TEMPLATE_FILE_PROP_KEY =
      "spark.kubernetes.executor.podTemplateFile";

  // Default state messages
  /** Message indicating that the driver has been requested from the resource scheduler. */
  public static final String DRIVER_REQUESTED_MESSAGE = "Requested driver from resource scheduler.";

  /** Message indicating that the Spark application completed successfully. */
  public static final String DRIVER_COMPLETED_MESSAGE = "Spark application completed successfully.";

  /**
   * Message indicating that the driver container terminated before SparkContext/SparkSession
   * initialization.
   */
  public static final String DRIVER_TERMINATED_BEFORE_INITIALIZATION_MESSAGE =
      "Driver container is terminated without SparkContext / SparkSession initialization.";

  /** Message indicating that the driver has failed init container(s). */
  public static final String DRIVER_FAILED_INIT_CONTAINERS_MESSAGE =
      "Driver has failed init container(s). Refer last observed status for details.";

  /** Message indicating that the driver has one or more failed critical container(s). */
  public static final String DRIVER_FAILED_MESSAGE =
      "Driver has one or more failed critical container(s), refer last observed status for "
          + "details.";

  /** Message indicating that the driver's critical container(s) exited with 0. */
  public static final String DRIVER_SUCCEEDED_MESSAGE =
      "Driver has critical container(s) exited with 0.";

  /** Message indicating that the driver's critical container(s) restarted unexpectedly. */
  public static final String DRIVER_RESTARTED_MESSAGE =
      "Driver has one or more critical container(s) restarted unexpectedly, refer last "
          + "observed status for details.";

  /** Message indicating that the Spark application has been shut down as requested. */
  public static final String APP_CANCELLED_MESSAGE =
      "Spark application has been shutdown as requested.";

  /**
   * Message indicating that Spark application resources were released after exceeding the
   * configured retain duration.
   */
  public static final String APP_EXCEEDED_RETAIN_DURATION_MESSAGE =
      "Spark application resources released after exceeding the configured retain duration.";

  /** Message indicating that the driver was unexpectedly removed. */
  public static final String DRIVER_UNEXPECTED_REMOVED_MESSAGE =
      "Driver removed. This could caused by 'exit' called in driver process with non-zero "
          + "code, involuntary disruptions or unintentional destroy behavior, check "
          + "Kubernetes events for more details.";

  /**
   * Message indicating that the driver has not responded to the initial health check request within
   * the allotted start-up time.
   */
  public static final String DRIVER_LAUNCH_TIMEOUT_MESSAGE =
      "The driver has not responded to the initial health check request within the "
          + "allotted start-up time. This can be configured by setting "
          + ".spec.applicationTolerations.applicationTimeoutConfig.";

  /** Message indicating that the driver has started running. */
  public static final String DRIVER_RUNNING_MESSAGE = "Driver has started running.";

  /** Message indicating that the driver has reached a ready state. */
  public static final String DRIVER_READY_MESSAGE = "Driver has reached ready state.";

  /** Message indicating that the Spark application has been created on the Kubernetes Cluster. */
  public static final String SUBMITTED_STATE_MESSAGE =
      "Spark application has been created on Kubernetes Cluster.";

  /** Message indicating that the application status cannot be processed. */
  public static final String UNKNOWN_STATE_MESSAGE = "Cannot process application status.";

  /** Message indicating that the maximum number of restart attempts has been exceeded. */
  public static final String EXCEED_MAX_RETRY_ATTEMPT_MESSAGE =
      "The maximum number of restart attempts (%d) has been exceeded.";

  /**
   * Message indicating that the maximum number of restart attempts has been exceeded on
   * failures.
   */
  public static final String EXCEED_MAX_RETRY_ATTEMPT_ON_FAILURE_MESSAGE =
      "The maximum number of restart attempts on consecutive failures (%d) has been exceeded.";

  /**
   * Message indicating that the maximum number of restart attempts has been exceeded on
   * scheduling failures.
   */
  public static final String EXCEED_MAX_RETRY_ATTEMPT_ON_SCHEDULING_FAILURE_MESSAGE =
      "The maximum number of restart attempts on consecutive scheduling failures (%d) " +
          "has been exceeded.";

  /** Message indicating a failure to request the driver from the scheduler backend. */
  public static final String SCHEDULE_FAILURE_MESSAGE =
      "Failed to request driver from scheduler backend.";

  /** Message indicating that the application is running healthy. */
  public static final String RUNNING_HEALTHY_MESSAGE = "Application is running healthy.";

  /**
   * Message indicating that the application is running with partial executor capacity (between min
   * and max, exclusive, with dynamic allocation disabled).
   */
  public static final String RUNNING_WITH_PARTIAL_CAPACITY_MESSAGE =
      "Application is running with executor count between minimum and maximum capacity, exclusive.";

  /**
   * Message indicating that the application is running with less than the minimal number of
   * requested initial executors.
   */
  public static final String INITIALIZED_WITH_BELOW_THRESHOLD_EXECUTORS_MESSAGE =
      "The application is running with less than minimal number of requested initial executors.";

  /**
   * Message indicating that the Spark application is running with less than the minimal number of
   * requested executors.
   */
  public static final String RUNNING_WITH_BELOW_THRESHOLD_EXECUTORS_MESSAGE =
      "The Spark application is running with less than minimal number of requested executors.";

  /**
   * Message indicating that the Spark application failed to get enough executors in the given time
   * threshold.
   */
  public static final String EXECUTOR_LAUNCH_TIMEOUT_MESSAGE =
      "The Spark application failed to get enough executors in the given time threshold.";

  /**
   * Message indicating that the application is suspended by spec.suspend after its driver was
   * requested.
   */
  public static final String APP_SUSPENDED_MESSAGE =
      "Application is suspended by spec.suspend, so its driver and executors are being released. "
          + "Setting spec.suspend to false resumes it with a new attempt once they are released.";

  /**
   * Message indicating that the suspended application is resumed by clearing spec.suspend, with a
   * new attempt.
   */
  public static final String APP_RESUMED_MESSAGE =
      "Application is resumed as spec.suspend is set to false, so a new attempt starts from "
          + "scratch.";

  /**
   * Message indicating that the application is evicted by Kueue after its driver was requested,
   * which is followed by the reason and the message of the eviction.
   */
  public static final String APP_EVICTED_MESSAGE =
      "Application is evicted by Kueue, so its driver and executors are being released before its "
          + "Workload. It is queued again with a new attempt then, or once the Workload is "
          + "reactivated if it was deactivated.";

  /** Message indicating that the application evicted by Kueue is submitted again. */
  public static final String APP_REQUEUED_MESSAGE =
      "Application is submitted again after its eviction by Kueue, so a new attempt starts from "
          + "scratch.";

  // Spark Cluster Messages
  /** Message indicating a failure to request the Spark cluster from the scheduler backend. */
  public static final String CLUSTER_SCHEDULE_FAILURE_MESSAGE =
      "Failed to request Spark cluster from scheduler backend.";

  /** Message indicating that the Spark cluster has been submitted to the Kubernetes Cluster. */
  public static final String CLUSTER_SUBMITTED_STATE_MESSAGE =
      "Spark cluster has been submitted to Kubernetes Cluster.";

  /** Message indicating that the cluster has reached a ready state. */
  public static final String CLUSTER_READY_MESSAGE = "Cluster has reached ready state.";

  /** Message indicating that the cluster is suspended by spec.suspend while it was running. */
  public static final String CLUSTER_SUSPENDED_MESSAGE =
      "Cluster is suspended by spec.suspend, so its master and workers are being released. "
          + "Setting spec.suspend to false resumes it once they are released.";

  /**
   * Message format indicating that the given master and worker pods of the suspended cluster are
   * stuck in terminating, so that it can be resumed only after they are gone.
   */
  public static final String CLUSTER_SUSPENDED_WITH_STUCK_PODS_MESSAGE =
      "Cluster is suspended, but its pods %s are still terminating past their grace period, e.g. "
          + "on a lost node. It can be resumed only after they are gone, since they keep the "
          + "names of the pods to create again.";

  /** Message indicating that the suspended cluster is resumed by clearing spec.suspend. */
  public static final String CLUSTER_RESUMED_MESSAGE =
      "Cluster is resumed as spec.suspend is set to false.";

  /**
   * Message indicating that the running cluster is evicted by Kueue, which is followed by the
   * reason and the message of the eviction.
   */
  public static final String CLUSTER_EVICTED_MESSAGE =
      "Cluster is evicted by Kueue, so its master and workers are being released before its "
          + "Workload. It is queued again then, or once the Workload is reactivated if it was "
          + "deactivated.";

  /** Message indicating that the cluster evicted by Kueue is submitted again. */
  public static final String CLUSTER_REQUEUED_MESSAGE =
      "Cluster is submitted again after its eviction by Kueue.";

  /**
   * Message indicating that the resources of the cluster are released after SchedulingFailure,
   * whose message tells the cause.
   */
  public static final String CLUSTER_RELEASED_AFTER_SCHEDULING_FAILURE_MESSAGE =
      "Cluster failed, since requesting its resources failed, and they are released. See the "
          + "preceding SchedulingFailure state for the cause.";

  /** Message indicating that the cluster status cannot be processed. */
  public static final String UNKNOWN_CLUSTER_STATE_MESSAGE = "Cannot process cluster status.";

  /** HTTP 429 Too Many Requests (not defined in {@link java.net.HttpURLConnection}). */
  public static final int HTTP_TOO_MANY_REQUESTS = 429;

  private Constants() {}
}
