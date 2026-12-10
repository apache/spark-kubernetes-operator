<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Migration Guide

This document lists the behavior changes of Apache Spark K8s Operator releases which may affect an
existing deployment, and how to restore the previous behavior where possible. When upgrading across
several releases, read every section in between.

New features which are disabled by default are not listed, and neither are changes which only
affect building the project, CI, tests or examples.

## Upgrading from 1.1 to 1.2

### Kubernetes and CRDs

- Since 1.2.0, the `v1` CRD of `SparkApplication` has the optional status fields
  `activeExecutors`, `readyExecutors`, `maxExecutorId` and `executorState`, see
  [Executor States](spark_custom_resources.md#executor-states). Since `helm upgrade` does not
  update CRDs, replace them before upgrading the operator, e.g. with the CRDs of the Helm chart
  `1.10.0`, which deploys 1.2.0. Otherwise, the API server drops these fields from the status.

  ```bash
  helm repo update
  helm pull spark/spark-kubernetes-operator --version 1.10.0 --untar
  kubectl replace -f spark-kubernetes-operator/crds/
  ```

### Helm Chart

- Since 1.2.0, the operator ClusterRole and Roles grant `get` on `replicasets` and `deployments` in
  the `apps` API group. The operator reads them to tell the executor pods of the Deployment
  allocator (`spark.kubernetes.allocation.pods.allocator=deployment`) of an application apart,
  for `status.activeExecutors` and the other executor fields. If you manage the operator Role or
  ClusterRole yourself, add them to it as well. Without them, the executors of the Deployment
  allocator are not counted, and the operator logs a warning once.

### Operator

- Since 1.2.0, the `reconciliation.cleanup` counters of the Java Operator SDK metrics are named
  after the kind of the custom resource like the other `operator.sdk` metrics, e.g.
  `operator.sdk.sparkapplication.reconciliation.cleanup` and
  `operator.sdk.sparkcluster.<namespace>.reconciliation.cleanup`. 1.1 named them
  `operator.sdk.resourceid.reconciliation.cleanup` and
  `operator.sdk.resourceid.<namespace>.reconciliation.cleanup`, and counted the cleanups of
  `SparkApplication` and `SparkCluster` resources together. Update the dashboards and alerts which
  use the old names, e.g. `operator_sdk_resourceid_reconciliation_cleanup_total` in Prometheus. To
  get the count of 1.1, add up the counters of both kinds.
- Since 1.2.0, the `operator_sdk_*_reconciliations_executions_total` and
  `operator_sdk_*_reconciliations_queue_size_total` metrics, which track the reconciliations in
  progress, decrease when a reconciliation finishes, whether it succeeds or fails. 0.9 through 1.1
  decreased them only when a reconciliation succeeded, so they grew by one with every failed
  reconciliation until the operator restarted. Also,
  `operator_sdk_sparkapplication_reconciliation_finished_total` and
  `operator_sdk_sparkcluster_reconciliation_finished_total` count only the successful
  reconciliations like 0.8 and earlier, while 0.9 through 1.1 counted the failed ones too. To count
  both, add `operator_sdk_sparkapplication_reconciliation_failed_total` and
  `operator_sdk_sparkcluster_reconciliation_failed_total` to them respectively.

### SparkApplication

- Since 1.2.0, `spark.dynamicAllocation.enabled` is read like Apache Spark reads it, `true` in any
  case and ignoring surrounding whitespace, e.g. `"true "` enables Dynamic Allocation. 1.1 read
  such a value as `false`, unlike Spark, which ran the application with Dynamic Allocation: with
  `restartPolicy: Never`, the operator set `spark.kubernetes.executor.deleteOnTermination` to
  `false` as for an application without Dynamic Allocation, and it could report
  `RunningWithPartialCapacity` from the number of executors in the spec. To keep the executor pods
  of such an application after it ends, set `spark.kubernetes.executor.deleteOnTermination` to
  `false` in its `sparkConf`.
- Since 1.2.0, the operator records `status.activeExecutors` and `status.readyExecutors` of every
  application, and `status.maxExecutorId` of an application with Dynamic Allocation, so it also
  writes the status of an application when one of its executors is added, becomes ready or is
  removed. 1.1 recorded none of them. To restore the previous behavior, set
  `spark.kubernetes.operator.reconciler.executorCountsEnabled` to `false`, which can also be
  overridden through dynamic configuration, and clears the fields of the applications which are
  not terminated.
- Since 1.2.0, the `Ingress`, `HTTPRoute` and `GRPCRoute` of `spec.driverServiceIngressList`,
  `spec.driverHttpRouteList` and `spec.driverGrpcRouteList` are created in the namespace of the
  application like their Services, ignoring `ingressMetadata.namespace`,
  `httpRouteMetadata.namespace` and `grpcRouteMetadata.namespace`. 1.1 created them in the given
  namespace, where they did not work, since their default rule referred to a Service of the same
  name in that namespace, and Kubernetes treats an owner reference to the driver pod in another
  namespace as absent, so they were subject to garbage collection. Likewise, their Services are
  created in the namespace of the application even if the driver pod template sets another one,
  and so are the resources which the feature steps of `spark.kubernetes.driver.pod.featureSteps`
  return with another namespace. There is no way to restore the previous behavior.

## Upgrading from 1.0 to 1.1

### Kubernetes and CRDs

- Since 1.1.0, `spark.apache.org/v1beta1` of the CRDs is deprecated and scheduled for removal in
  2.0.0. Its schema is no longer updated, e.g. it lacks `spec.suspend`. Use `spark.apache.org/v1`.
- Since 1.1.0, K8s 1.35 or newer is recommended instead of 1.34.
- Since 1.1.0, the CRDs have `spec.suspend` and the `Suspended` state for `SparkApplication` and
  `SparkCluster`. Since `helm upgrade` does not update CRDs, replace them
  before upgrading the operator, e.g. with the CRDs of the Helm chart `1.9.0`, which deploys
  1.1.0. Otherwise, the API server rejects or drops `spec.suspend`, and rejects the `Suspended`
  state.

  ```bash
  helm repo update
  helm pull spark/spark-kubernetes-operator --version 1.9.0 --untar
  kubectl replace -f spark-kubernetes-operator/crds/
  ```

- Since 1.1.0, the `v1` CRD of `SparkApplication` no longer has `sessionPersistence.idleTimeout` in
  the `rules` of `spec.driverHttpRouteList[].httpRouteSpec` and
  `spec.driverGrpcRouteList[].grpcRouteSpec`, since the Gateway API model of Kubernetes Client
  7.9.0 (Gateway API 1.6.0) dropped it. Once the CRD is replaced, the API server drops the field
  from the resources, so remove it from them. There is no way to restore it.

### Helm Chart

- Since 1.1.0, `helm upgrade --reuse-values` from chart `1.8.0` fails, since it renders the new
  chart with the default values of chart `1.8.0`, which lack
  `operatorDeployment.networkPolicy.enabled`, `operatorConfiguration.dynamicConfig.enabled` and
  `operatorRbac.kueue` that the chart schema now requires. Use `--reset-then-reuse-values` of Helm
  3.14 or newer, or pass the values file again with `-f`.
- Since 1.1.0, `operatorDeployment.networkPolicy.enable` and
  `operatorConfiguration.dynamicConfig.enable` are deprecated in favor of `enabled`, and
  `helm install` and `helm upgrade` print a warning for them. They are still honored until chart
  `2.0.0`: a feature is enabled when either key is `true`, so a legacy `enable: true` must be
  removed to disable it.
- Since 1.1.0, `operatorRbac.configManagement.create: false` takes effect. The chart then no longer
  creates the Role and RoleBinding for the `configMap` source of the dynamic config, which 1.0
  created regardless. To restore the behavior before 1.1.0, set it to `true`, the default.
- Since 1.1.0, the operator ClusterRole and Roles grant only `get`, `create` and `patch` on
  `events`, which are the verbs the operator uses. 1.0 also granted `list`, `watch`, `update` and
  `delete`. If other workloads use the operator ServiceAccount and need them, grant them with
  another Role or ClusterRole.
- Since 1.1.0, the workload ClusterRole and Roles also grant `get`, `create` and `delete` on
  `deployments` in the `apps` API group, and `get` and `update` on the `scale` subresource of
  `statefulsets` and `deployments`. Spark drivers need them for
  `spark.kubernetes.allocation.pods.allocator=deployment` of Spark 4.2.0 or newer, and to scale
  the executor StatefulSet or Deployment, e.g. with dynamic allocation. With 1.0, such a driver
  failed to start, since creating the Deployment or scaling the StatefulSet was forbidden. To keep
  the rules of 1.0, set `workloadResources.clusterRole.create` and `workloadResources.role.create`
  to `false`, and grant them with your own Role or ClusterRole.
- Since 1.1.0, the workload ClusterRole and Roles grant `deletecollection` on `pods`, `services`,
  `configmaps` and `persistentvolumeclaims`, which Spark drivers need to delete the resources of
  their application by label selector. 1.0 did not grant it, so drivers logged errors like
  `cannot deletecollection resource "services"` when they stopped, and left the driver service,
  the on-demand PVCs and the executor pods and configmaps until the driver pod was deleted, e.g.
  as long as `resourceRetainPolicy` retained it. With dynamic allocation, they could not delete
  unneeded pending executor pods either. If you manage the workload Role or ClusterRole yourself,
  add `deletecollection` to it as well. To keep the driver service and the executor pods and
  configmaps, set `spark.kubernetes.driver.service.deleteOnTermination` and
  `spark.kubernetes.executor.deleteOnTermination` to `false`.
- Since 1.1.0, the workload ClusterRole and Roles also grant `patch` on the `resize` subresource of
  `pods`, and `get` on `pods` in the `metrics.k8s.io` API group. Spark drivers need them for
  `org.apache.spark.scheduler.cluster.k8s.ExecutorResizePlugin` of Spark 4.2.0 or newer, which
  reads the memory usage of the executor pods from the metrics API and raises their memory in
  place. With 1.0, the plugin silently did nothing, since both requests were forbidden. If you
  manage the workload Role or ClusterRole yourself, add them to it as well. To keep the rules of
  1.0, set `workloadResources.clusterRole.create` and `workloadResources.role.create` to `false`,
  and grant them with your own Role or ClusterRole.
- Since 1.1.0, each option of `operatorDeployment.operatorPod.operatorContainer.jvmArgs` is passed
  to the operator JVM as its own argument. 1.0 passed the whole value as one argument, which the
  JVM took as a single `-Dfile.encoding` system property, so the other options had no effect. The
  default options now take effect, e.g. the Parallel GC and a heap of 80% of the container memory
  limit (`2Gi` by default), fully touched at startup, instead of at most 25%. An
  `OutOfMemoryError` now crashes the JVM, so the container restarts. Keep a memory limit on the
  operator container, since the percentages apply to the node memory otherwise. The options also
  take precedence over `JAVA_TOOL_OPTIONS` and `JDK_JAVA_OPTIONS` in `operatorContainer.env`, and
  cannot contain a space, since the value is split on spaces. To restore the behavior before
  1.1.0, set `jvmArgs` to `-Dfile.encoding=UTF8`.
- Since 1.1.0, `operatorConfiguration.append` is removed, and the chart no longer reads
  `conf/log4j2.properties` and `conf/spark-operator.properties` in the chart directory, which it
  has never included. A values file which still sets `append` keeps working, since the key is
  ignored. If you added such files to the chart, prepend their content to
  `operatorConfiguration.log4j2.properties` and `operatorConfiguration.spark-operator.properties`
  respectively to restore the behavior before 1.1.0.
- Since 1.1.0, the chart creates a sentinel in every namespace of
  `workloadResources.sparkApplicationSentinel.sentinelNamespaces.data` and
  `workloadResources.sparkClusterSentinel.sentinelNamespaces.data`. 1.0 rendered the sentinels of
  each list into one YAML document, so only the one in the last namespace was created.
  `helm upgrade` creates the others, and fails if one of these namespaces does not exist. The
  operator health probe also checks the new sentinels in the namespaces which the operator
  watches. To restore the behavior before 1.1.0, list only the last namespace.

### Operator

- Since 1.1.0, a non-positive `spark.kubernetes.operator.reconciler.retry.maxIntervalSeconds`,
  which is the default, leaves the interval between retries on reconciliation errors unlimited as
  documented. 1.0 capped it at about 15 seconds, so with the other defaults, the retries now span
  about 49 minutes instead of about 3 minutes. To restore the behavior before 1.1.0, set it to
  `15`.
- Since 1.1.0, the `_sum` of the Prometheus summaries of the operator histograms and timers, e.g.
  `kubernetes_client_http_response_latency_seconds_sum`, is the sum of all recorded values. 1.0
  exported the mean of roughly the last 5 minutes multiplied by the count instead, which can
  decrease between scrapes, so `rate()` of it and the average derived from it were wrong. Also, the
  `0.5` and `0.999` quantiles of the `operator_sdk_*` histograms are the median and the 99.9th
  percentile instead of the mean and the 99th percentile. A histogram or timer of a custom metrics
  source has no `_sum` unless it is a `SummingHistogram` or a `SummingTimer`.
- Since 1.1.0, a Boolean configuration property accepts `true` or `false` in any case, ignoring
  surrounding whitespace, like Apache Spark. Any other value, e.g. `0`, `1`, `yes` or `off`, is
  ignored, and the default value is used. 1.0 ignored a value like `False` or `TRUE` and used the
  default value, while it took `0` as `false` and any other integer as `true`. Likewise, `null`
  falls back to the default value for a property of any type, while 1.0 failed with a
  `NullPointerException` for most properties. The operator logs each invalid value once as a
  warning, instead of as an error with a stack trace whenever it reads the value. Use `true` or
  `false`, which behave the same in both versions.
- Since 1.1.0, the operator publishes Kubernetes `Event` objects about `SparkApplication` and
  `SparkCluster` resources into their namespaces, e.g. whenever a resource transitions into a new
  state, since `spark.kubernetes.operator.events.enabled` is `true` by default. 1.0 published
  none. Publishing them requires the `get`, `create` and `patch` permissions on `events` in the
  core API group, which the Helm chart grants. Without them, e.g. if you manage the RBAC of the
  operator yourself, the operator logs a `Could not record ... event` warning for each event. An
  event exporter may also forward the `Warning` events, such as `Failed`, to chat or alerting
  services outside the cluster. To restore the behavior before 1.1.0, set
  `spark.kubernetes.operator.events.enabled` to `false`. See
  [Kubernetes Events](configuration.md#kubernetes-events) for details.
- Since 1.1.0, `spark.redaction.regex` defaults to
  `(?i)secret|password|token|access[.]?key|credential`, the default of Apache Spark 4.3.0, so the
  operator also redacts the configuration properties whose keys or values contain `credential` in
  its logs. To restore the behavior before 1.1.0, set it to
  `(?i)secret|password|token|access[.]?key`.

### SparkApplication

- Since 1.1.0, when the operator retries creating the driver resources of an application, it waits
  as long as the `Retry-After` hint of the API server asks, capped at
  `spark.kubernetes.operator.api.secondaryResourceCreateMaxBackoffMillis`. 1.0 ignored the hint,
  and retried errors other than `409` and `429`, e.g. `503`, right away. A request which the API
  server never answered, e.g. on a connection reset or a timeout, is retried with exponential
  backoff too, while 1.0 failed the attempt with `SchedulingFailure` at once. The number of
  attempts is still bounded by `spark.kubernetes.operator.api.secondaryResourceCreateMaxAttempts`.
- Since 1.1.0, the duration of an attempt which is compared with `restartCounterResetMillis` is
  measured from the first state after `Submitted` or `ScheduledToRestart`, normally
  `DriverRequested`, instead of from `Submitted` or `ScheduledToRestart`. The restart backoff no
  longer counts, so an attempt which reset the restart counters in 1.0 may not reset them, and the
  application may reach `maxRestartAttempts` earlier. To keep a similar threshold, decrease
  `restartCounterResetMillis` by the restart backoff, e.g. `restartBackoffMillis`.
- Since 1.1.0, an application which is configured to restart ends in `ResourceReleased` instead of
  `TerminatedWithoutReleaseResources` after its last attempt, even if its `resourceRetainPolicy`
  retains the resources, since they are released at the end of every attempt. So
  `resourceRetainDurationMillis` no longer applies to it, while `ttlAfterStopMillis` still deletes
  it at the same time as in 1.0. A tool which waits for `TerminatedWithoutReleaseResources` has to
  wait for `ResourceReleased` instead.
- Since 1.1.0, an application whose driver pod fails before any of its containers starts, e.g.
  when the pod is evicted or its node is deleted, moves to `Failed`, or `DriverEvicted` if it is
  evicted, right away. 1.0 kept it in `DriverRequested` until `DriverStartTimedOut`, or forever if
  `driverStartTimeoutMillis` was disabled. Since `DriverStartTimedOut` is an infrastructure failure
  while the others are not, `restartPolicy: OnInfrastructureFailure` no longer restarts such an
  application. Use `OnFailure` to restart it.
- Since 1.1.0, a `ClientMode` application fails once, and then terminates or restarts like any
  other failed application. 1.0 failed it again on every reconciliation, so it could not be
  deleted, and its status may have grown too large to update. If such an application still cannot
  be deleted, remove its finalizer by hand, e.g.
  `kubectl patch sparkapp <name> --type=merge -p '{"metadata":{"finalizers":null}}'`.
- Since 1.1.0, only the driver container of the driver pod decides whether the application has
  started, succeeded or failed. Like Apache Spark, it is the container of the driver pod template
  which `spark.kubernetes.driver.podTemplateContainerName` names, or else its first container, or
  `spark-kubernetes-driver` without a pod template. 1.0 considered all containers unless the
  property was set, so an application moved to `Succeeded` or `Failed` as soon as a sidecar
  container, e.g. a log collector or `istio-proxy`, exited, and its driver pod was deleted while
  the driver was still running, unless `resourceRetainPolicy` retained it. Likewise, an
  application with a sidecar container moves to `DriverStarted` when the driver container is ready
  instead of any container, so a driver container whose image cannot be pulled ends in
  `DriverStartTimedOut`, which `restartPolicy: OnInfrastructureFailure` restarts, instead of
  `DriverReadyTimedOut`. An application whose sidecar container exits before the driver pod is
  ready ends in `DriverReadyTimedOut` after `driverReadyTimeoutMillis`, instead of `Succeeded` or
  `Failed` right away, since the pod does not become ready. If the driver container is not found,
  e.g. since the first container of the pod template file of
  `spark.kubernetes.driver.podTemplateFile` has another name, all containers are considered as in
  1.0, so set `spark.kubernetes.driver.podTemplateContainerName` for such a pod template file.
- Since 1.1.0, a sidecar container of the driver pod, i.e. an init container with
  `restartPolicy: Always`, no longer fails the application when it exits with a non-zero code,
  since Kubernetes restarts it and does not fail the pod for it.
- Since 1.1.0, the operator builds the driver pod with Apache Spark 4.3.0 instead of 4.2.0,
  whatever `spec.runtimeVersions.sparkVersion` is, so the driver container always takes its
  `allowPrivilegeEscalation` from `spark.kubernetes.driver.securityContext.allowPrivilegeEscalation`,
  which is `false` by default. 1.0 kept a `true` set by the driver pod template. To restore the
  behavior before 1.1.0, set the property to `true` in `spec.sparkConf`.
- Since 1.1.0, for the same reason, the `SPARK_USER` environment variable of the driver container
  is `spec.proxyUser` if it is set. 1.0 always used the user of the operator process, e.g. `spark`.
  To restore the behavior before 1.1.0, set `spark.kubernetes.driverEnv.SPARK_USER` to that user in
  `spec.sparkConf`.

### SparkCluster

The changes of the master and worker resources below apply when the operator creates them, i.e. to
a `SparkCluster` created after the upgrade. A running `SparkCluster` keeps its resources until it
is recreated, e.g. by suspending and resuming it with [`spec.suspend`](spark_custom_resources.md#suspend).

- Since 1.1.0, the master and worker containers use the `apache/spark:4.3.0` image instead of
  `apache/spark:4.2.0` when `spark.kubernetes.container.image` is not set in `spec.sparkConf`. To
  restore the behavior before 1.1.0, set it to `apache/spark:4.2.0`.
- Since 1.1.0, the workers start the external shuffle service by default, so that dynamic
  allocation works out of the box. To restore the behavior before 1.1.0, set
  `spark.shuffle.service.enabled` to `false` in `spec.sparkConf`.
- Since 1.1.0, the NetworkPolicy of the workers also admits ingress from every driver pod
  (`spark-role: driver`) in the namespace, so that the driver of an application running on the
  cluster can fetch task results larger than `spark.task.maxDirectResultSize` from the executors.
  1.0 admitted only the pods of the cluster.
- Since 1.1.0, the `terminationGracePeriodSeconds` of the master and worker pod templates is
  respected. 1.0 always overwrote it with `0`, which is still the default. To restore the behavior
  before 1.1.0, remove it from the pod templates.
- Since 1.1.0, the `dnsConfig` of the worker pod template is kept, and the domain of the worker
  service is appended to its `searches`. 1.0 replaced the whole `dnsConfig`. To restore the
  behavior before 1.1.0, remove `dnsConfig` from the worker pod template.
- Since 1.1.0, a cluster whose master and worker resources cannot be requested because of a
  failure which may clear on its own, e.g. a timeout, a `429`, a `500` or a request which the API
  server never answered, stays `Submitted` and is retried at the next reconciliation, instead of
  failing with `SchedulingFailure` and then `Failed`. A request which the API server rejected
  still fails the cluster.
- Since 1.1.0, a cluster which fails with `SchedulingFailure`, e.g. since a `ResourceQuota` or an
  admission webhook rejects one of its resources, deletes the resources which it may have requested
  before the failure, i.e. the master and worker StatefulSets and Services, the NetworkPolicy, and
  the HorizontalPodAutoscaler and PodDisruptionBudget of the workers. Then it moves to
  `ResourceReleased` with the message
  `Cluster failed, since requesting its resources failed, and they are released. See the preceding SchedulingFailure state for the cause.`
  1.0 moved it to `Failed` with the message `Cannot process cluster status.` instead, and kept
  them until the `SparkCluster` was deleted, e.g. a master which was requested before its workers
  were rejected kept running. A tool which waits for `Failed` has to wait for `ResourceReleased`
  instead. A `Failed` cluster which 1.0 left behind is not released, so delete it to release its
  resources.

### Docker Image

- Since 1.1.0, the image is based on `alpine:3.24` instead of `alpine:3.23`, and it does not
  install `libstdc++`, which the operator does not use. An image built on top of it which needs
  the package has to install it.

  ```dockerfile
  FROM apache/spark-kubernetes-operator:1.1.0
  USER root
  RUN apk add --no-cache libstdc++
  USER spark
  ```

### Java API

- Since 1.1.0, `org.apache.spark.k8s.operator.Constants` is `final` and has a private constructor,
  so it cannot be extended or instantiated.
- Since 1.1.0, `ApplicationStatus.terminateOrRestart(RestartConfig, ResourceRetainPolicy, String, boolean)`
  is deprecated for removal. It ignores `resourceRetainPolicy`, so it no longer returns
  `TerminatedWithoutReleaseResources`. Use `terminateOrRestart(RestartConfig, String, boolean)`
  instead.
- Since 1.1.0, `ApplicationStateSummary` and `ClusterStateSummary` have the `Suspended` constant,
  so an exhaustive `switch` over either needs a case for it.
- Since 1.1.0, `ModelUtils.findDriverMainContainerStatus` returns only the status of the driver
  container, which it finds like Apache Spark, even if
  `spark.kubernetes.driver.podTemplateContainerName` is not set. 1.0 returned the statuses of all
  containers in that case, and none if the property named no container. Like Apache Spark, it also
  ignores the property without a pod template. If the driver container is not found, it returns
  the statuses of all containers.
