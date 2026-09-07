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

# Operations

## Compatibility

- Java 21 or newer
- Kubernetes version compatibility:
  - k8s version >= 1.35 is recommended. Operator attempts to be as API compatible as possible, but
      patch support will not be performed on k8s versions that reached EOL.
- Spark versions 4.0 or above.
- Kueue version >= 0.20.0 is required when the Kueue integration is enabled.

## Optional Prerequisites

- **Gateway API v1 CRDs** (`httproutes.gateway.networking.k8s.io`,
  `grpcroutes.gateway.networking.k8s.io`) — required only when SparkApplications use
  `spec.driverHttpRouteList` or `spec.driverGrpcRouteList`. These CRDs are not bundled with the
  operator; install them from
  [sigs.k8s.io/gateway-api](https://gateway-api.sigs.k8s.io/guides/) (or a Gateway API
  implementation such as Istio) before submitting SparkApplications that request Gateway API
  routing. If the CRDs are missing, reconciliation of such SparkApplications will fail with a
  `no matches for kind "HTTPRoute"` error from the Kubernetes API.
- **Kueue** (`workloads.kueue.x-k8s.io`, `resourceflavors.kueue.x-k8s.io`,
  `workloadpriorityclasses.kueue.x-k8s.io`) — required only when `operatorRbac.kueue.enabled` is
  set. Kueue is not bundled with the operator; install it from
  [kueue.sigs.k8s.io](https://kueue.sigs.k8s.io/docs/installation/), and set up its queues, e.g.
  with [kueue-single-clusterqueue-setup.yaml](../examples/kueue-single-clusterqueue-setup.yaml). Kueue's
  `integrations.externalFrameworks` does not need to list `SparkApplication` or `SparkCluster`:
  the operator manages the `Workload` objects for them, so Kueue does not have to
  recognize the Spark custom resources as job kinds. `operatorRbac.kueue.enabled` also sets
  `spark.kubernetes.operator.kueue.enabled`, which enables the Kueue integration of the operator.
  The operator then watches `Workload` resources, so that an admission starts the queued resource
  right away. The watch requires Kueue to be installed before the operator starts; otherwise the
  operator reports itself unhealthy. Without the integration, the operator ignores the
  `kueue.x-k8s.io/queue-name` label and does not access any Kueue resource. The cluster-scoped
  `resourceflavors`, `workloadpriorityclasses` and `priorityclasses` are granted only by
  `clusterRole.create`. Without the permission, the priority of a `Workload` is skipped with a
  warning, while the `ResourceFlavor`s which Kueue assigned cannot be read at all, so an admitted
  resource is held until the permission is granted. `operatorRbac.kueue.enabled` also installs a
  cluster-scoped `ValidatingAdmissionPolicy` and its binding, so whoever installs or upgrades the
  chart needs access to the `validatingadmissionpolicies` and `validatingadmissionpolicybindings`
  of `admissionregistration.k8s.io`. See [Kueue](spark_custom_resources.md#kueue) for how
  resources opt into queueing and for the policy.

## Spark Application Namespaces

By default, Spark applications are created in the same namespace as the operator deployment.
You many also configure the chart deployment to add necessary RBAC resources for
applications to enable them running in additional namespaces.

## Overriding configuration parameters during Helm install

Helm provides different ways to override the default installation parameters (contained
in `values.yaml`) for the Helm chart.

To override single parameters you can use `--set`, for example:

```bash
helm install spark \
   --set image.repository=<my_registry>/spark-kubernetes-operator \
   -f build-tools/helm/spark-kubernetes-operator/values.yaml \
   build-tools/helm/spark-kubernetes-operator/
```

You can also provide multiple custom values file by using the `-f` flag, the latest takes
higher precedence:

```bash
helm install spark \
   -f build-tools/helm/spark-kubernetes-operator/values.yaml \
   -f my_values.yaml \
   build-tools/helm/spark-kubernetes-operator/
```

The configurable parameters of the Helm chart and which default values as detailed in the
following table:

| Parameters                                                       | Description                                                                                                                                                                    | Default value                                                                                           |
|------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------|
| image.repository                                                 | The image repository of spark-kubernetes-operator.                                                                                                                             | apache/spark-kubernetes-operator                                                                        |
| image.pullPolicy                                                 | The image pull policy of spark-kubernetes-operator.                                                                                                                            | IfNotPresent                                                                                            |
| image.tag                                                        | The image tag of spark-kubernetes-operator.                                                                                                                                    | 1.2.0-SNAPSHOT                                                                                          |
| image.digest                                                     | The image digest of spark-kubernetes-operator. If set then it takes precedence and the image tag will be ignored.                                                              |                                                                                                         |
| imagePullSecrets                                                 | The image pull secrets of spark-kubernetes-operator.                                                                                                                           |                                                                                                         |
| nameOverride                                                     | Override the chart name used in the names and labels of the created resources.                                                                                                 |                                                                                                         |
| operatorDeployment.replicas                                      | Operator replica count. Must be 1 unless leader election is configured.                                                                                                        | 1                                                                                                       |
| operatorDeployment.strategy.type                                 | Operator pod upgrade strategy. Must be Recreate unless leader election is configured.                                                                                          | Recreate                                                                                                |
| operatorDeployment.networkPolicy.enabled                         | When enabled, a NetworkPolicy allows ingress to the operator pod only on the health probe and metrics ports. Requires a CNI plugin with NetworkPolicy support.                 | false                                                                                                   |
| operatorDeployment.networkPolicy.enable                          | Deprecated, use `operatorDeployment.networkPolicy.enabled`. Still honored: `enable: true` wins over `enabled: false`. Removed in chart 2.0.0 (SPARK-59533).                    |                                                                                                         |
| operatorDeployment.networkPolicy.metricsIngress                  | List of NetworkPolicyPeer(s) allowed to reach the metrics port, e.g. the Prometheus scraper. When empty, ingress to the metrics port is denied.                                |                                                                                                         |
| operatorDeployment.operatorPod.annotations                       | Custom annotations to be added to the operator pod                                                                                                                             |                                                                                                         |
| operatorDeployment.operatorPod.labels                            | Custom labels to be added to the operator pod                                                                                                                                  |                                                                                                         |
| operatorDeployment.operatorPod.affinity                          | Custom affinity to be added to the operator pod.                                                                                                                               |                                                                                                         |
| operatorDeployment.operatorPod.nodeSelector                      | Custom nodeSelector to be added to the operator pod.                                                                                                                           |                                                                                                         |
| operatorDeployment.operatorPod.tolerations                       | Custom tolerations to be added to the operator pod.                                                                                                                            |                                                                                                         |
| operatorDeployment.operatorPod.topologySpreadConstraints         | Custom topologySpreadConstraints to be added to the operator pod.                                                                                                              |                                                                                                         |
| operatorDeployment.operatorPod.dnsPolicy                         | DNS policy to be used by the operator pod.                                                                                                                                     |                                                                                                         |
| operatorDeployment.operatorPod.dnsConfig                         | DNS configuration to be used by the operator pod.                                                                                                                              |                                                                                                         |
| operatorDeployment.operatorPod.volumes                           | Additional volumes to be added to the operator pod.                                                                                                                            |                                                                                                         |
| operatorDeployment.operatorPod.priorityClassName                 | Priority class name to be used for the operator pod                                                                                                                            |                                                                                                         |
| operatorDeployment.operatorPod.securityContext                   | Security context overrides for the operator pod                                                                                                                                |                                                                                                         |
| operatorDeployment.operatorPod.operatorContainer.jvmArgs         | JVM arg override for the operator container.                                                                                                                                   | `"-Dfile.encoding=UTF8 -XX:+CrashOnOutOfMemoryError -XX:ErrorFile=/dev/stderr -XX:+UseParallelGC -XX:InitialRAMPercentage=80 -XX:MaxRAMPercentage=80 -XX:+AlwaysPreTouch -XX:+UseCompactObjectHeaders"` |
| operatorDeployment.operatorPod.operatorContainer.env             | Custom env to be added to the operator container.                                                                                                                              |                                                                                                         |
| operatorDeployment.operatorPod.operatorContainer.envFrom         | Custom envFrom to be added to the operator container, e.g. for downward API.                                                                                                   |                                                                                                         |
| operatorDeployment.operatorPod.operatorContainer.volumeMounts    | Additional volume mounts to be added to the operator container.                                                                                                                |                                                                                                         |
| operatorDeployment.operatorPod.operatorContainer.probes          | Probe config for the operator container.                                                                                                                                       |                                                                                                         |
| operatorDeployment.operatorPod.operatorContainer.metrics.port    | Metrics port of the operator container.                                                                                                                                        | 19090                                                                                                   |
| operatorDeployment.operatorPod.operatorContainer.securityContext | Security context overrides for the operator container.                                                                                                                         | run as non root for baseline security standard compliance                                               |
| operatorDeployment.operatorPod.operatorContainer.resources       | Resources for the operator container.                                                                                                                                          | memory 2Gi, ephemeral storage 2Gi and 1 cpu                                                             |
| operatorDeployment.operatorPod.additionalContainers              | Additional containers to be added to the operator pod, e.g. sidecar.                                                                                                           |                                                                                                         |
| operatorRbac.serviceAccount.create                               | Whether to create service account for operator to use.                                                                                                                         | true                                                                                                    |
| operatorRbac.serviceAccount.name                                 | Name of the operator ServiceAccount.                                                                                                                                           | `"spark-operator"`                                                                                      |
| operatorRbac.clusterRole.create                                  | Whether to create ClusterRole for operator to use.                                                                                                                             | true                                                                                                    |
| operatorRbac.clusterRole.name                                    | Name of the operator ClusterRole.                                                                                                                                              | `"spark-operator-clusterrole"`                                                                          |
| operatorRbac.clusterRoleBinding.create                           | Whether to create ClusterRoleBinding for operator to use.                                                                                                                      | true                                                                                                    |
| operatorRbac.clusterRoleBinding.name                             | Name of the operator ClusterRoleBinding.                                                                                                                                       | `"spark-operator-clusterrolebinding"`                                                                   |
| operatorRbac.role.create                                         | Whether to create Role for operator to use in each workload namespace(s). At least one of `clusterRole.create` or `role.create` should be enabled                              | false                                                                                                   |
| operatorRbac.role.name                                           | Name of the operator Role                                                                                                                                                      | `"spark-operator-role"`                                                                                 |
| operatorRbac.roleBinding.create                                  | Whether to create RoleBinding for operator to use. At least one of `clusterRoleBinding.create` or `roleBinding.create` should be enabled                                       | false                                                                                                   |
| operatorRbac.roleBinding.name                                    | Name of the operator RoleBinding in each workload namespace(s).                                                                                                                | `"spark-operator-rolebinding"`                                                                          |
| operatorRbac.roleBinding.roleRef                                 | RoleRef for the created Operator RoleBinding. Override this when you want the created RoleBinding refer to ClusterRole / Role that's different from the default operator Role. | Refers to default `operatorRbac.role.name`                                                              |
| operatorRbac.configManagement.create                             | Enable this to create a Role for operator configuration management (hot property loading from ConfigMap). Requires `dynamicConfig` with the `configMap` source.                | true                                                                                                    |
| operatorRbac.configManagement.roleName                           | Role name for operator configuration management.                                                                                                                               | `"spark-operator-config-monitor"`                                                                       |
| operatorRbac.configManagement.roleBindingName                    | RoleBinding name for operator configuration management.                                                                                                                        | `"spark-operator-config-monitor-role-binding"`                                                          |
| operatorRbac.kueue.enabled                                       | Grant the operator access to Kueue `workloads`, `resourceflavors`, `workloadpriorityclasses` and to `priorityclasses`, and enable the Kueue integration (`spark.kubernetes.operator.kueue.enabled`). The cluster-scoped ones need `clusterRole.create`. It also installs a `ValidatingAdmissionPolicy` which keeps the `kueue.x-k8s.io/queue-name` label of a started resource. See [Optional Prerequisites](#optional-prerequisites). | false                                                                                                   |
| operatorRbac.labels                                              | Labels to be applied on all created `operatorRbac` resources.                                                                                                                  | `"app.kubernetes.io/component": "operator-rbac"`                                                        |
| operatorRbac.annotations                                         | Annotations to be applied on all created `operatorRbac` resources.                                                                                                             |                                                                                                         |
| workloadResources.namespaces.create                              | Whether to create dedicated namespaces for Spark workload.                                                                                                                     | true                                                                                                    |
| workloadResources.namespaces.overrideWatchedNamespaces           | When enabled, operator would by default only watch namespace(s) provided in data field.                                                                                        | true                                                                                                    |
| workloadResources.namespaces.data                                | List of namespaces to create for Spark workload. The chart namespace would be used if this is empty.                                                                           |                                                                                                         |
| workloadResources.clusterRole.create                             | When enabled, a ClusterRole would be created for Spark workload to use.                                                                                                        | true                                                                                                    |
| workloadResources.clusterRole.name                               | Name of the Spark workload ClusterRole.                                                                                                                                        | "spark-workload-clusterrole"                                                                            |
| workloadResources.role.create                                    | When enabled, a Role would be created in each namespace for Spark workload. At least one of `clusterRole.create` or `role.create` should be enabled.                           | false                                                                                                   |
| workloadResources.role.name                                      | Name for Spark workload Role.                                                                                                                                                  | "spark-workload-role"                                                                                   |
| workloadResources.roleBinding.create                             | When enabled, a RoleBinding would be created in each namespace for Spark workload. This shall be enabled unless access is configured from 3rd party.                           | true                                                                                                    |
| workloadResources.roleBinding.name                               | Name of the Spark workload RoleBinding.                                                                                                                                        | "spark-workload-rolebinding"                                                                            |
| workloadResources.serviceAccount.create                          | Whether to create a service account for Spark workload.                                                                                                                        | true                                                                                                    |
| workloadResources.serviceAccount.name                            | The name of Spark workload service account.                                                                                                                                    | `spark`                                                                                                 |
| workloadResources.labels                                         | Labels to be applied for all workload resources.                                                                                                                               | `"app.kubernetes.io/component": "spark-workload"`                                                       |
| workloadResources.annotations                                    | Annotations to be applied for all workload resources.                                                                                                                          | `"helm.sh/resource-policy": keep`                                                                       |
| workloadResources.sparkApplicationSentinel.create                | If enabled, sentinel resources will be created for operator to watch and reconcile for the health probe purpose.                                                               | false                                                                                                   |
| workloadResources.sparkApplicationSentinel.name                  | Name for sentinel resources.                                                                                                                                                   | "spark-app-sentinel"                                                                                    |
| workloadResources.sparkApplicationSentinel.sentinelNamespaces.data | A list of namespaces where sentinel resources will be created in. Note that these namespaces have to be a subset of `workloadResources.namespaces.data`.                       |                                                                                                         |
| workloadResources.sparkClusterSentinel.create                    | If enabled, sentinel resources will be created for operator to watch and reconcile for the health probe purpose.                                                               | false                                                                                                   |
| workloadResources.sparkClusterSentinel.name                      | Name for sentinel resources.                                                                                                                                                   | "spark-cluster-sentinel"                                                                                    |
| workloadResources.sparkClusterSentinel.sentinelNamespaces.data   | A list of namespaces where sentinel resources will be created in. Note that these namespaces have to be a subset of `workloadResources.namespaces.data`.                       |                                                                                                         |
| operatorConfiguration.configMap.annotations                      | Annotations to be applied for the operator configuration config map.                                                                                                           |                                                                                                         |
| operatorConfiguration.configMap.labels                           | Labels to be applied for the operator configuration config map.                                                                                                                |                                                                                                         |
| operatorConfiguration.log4j2.properties                          | The default log4j2 configuration.                                                                                                                                              | Refer default [values.yaml](../build-tools/helm/spark-kubernetes-operator/values.yaml)                  |
| operatorConfiguration.spark-operator.properties                  | The default operator configuration.                                                                                                                                            |                                                                                                         |
| operatorConfiguration.metrics.properties                         | The default operator metrics (sink) configuration.                                                                                                                             |                                                                                                         |
| operatorConfiguration.dynamicConfig.create                       | If set to true, a config map would be created & watched by operator as source of truth for hot properties loading.                                                             | false                                                                                                   |
| operatorConfiguration.dynamicConfig.enabled                      | If set to true, operator would honor the created config map as source of truth for hot properties loading.                                                                     | false                                                                                                   |
| operatorConfiguration.dynamicConfig.enable                       | Deprecated, use `operatorConfiguration.dynamicConfig.enabled`. Still honored: `enable: true` wins over `enabled: false`. Removed in chart 2.0.0 (SPARK-59533).                 |                                                                                                         |
| operatorConfiguration.dynamicConfig.source                       | Source of the dynamic config: `configMap` (watched via informer, requires RBAC to read config maps) or `file` (periodically reloaded from the mounted config map).             | `configMap`                                                                                             |
| operatorConfiguration.dynamicConfig.annotations                  | Annotations to be applied for the dynamicConfig resources.                                                                                                                     | `"helm.sh/resource-policy": keep`                                                                       |
| operatorConfiguration.dynamicConfig.data                         | Data field (key-value pairs) that acts as hot properties in the config map.                                                                                                    | `spark.kubernetes.operator.reconciler.intervalSeconds: "60"`                                            |

For more information check the [Helm documentation](https://helm.sh/docs/helm/helm_install/).

__Notice__: The pod resources should be set as your workload in different environments to
achieve a matched K8s pod QoS. See
also [Pod Quality of Service Classes](https://kubernetes.io/docs/concepts/workloads/pods/pod-qos/#quality-of-service-classes).

## Restricting Network Access to the Operator

The operator serves two plain-HTTP endpoints without authentication: the health probes
(port 19091 by default) and the Prometheus metrics (port 19090 by default). To restrict
in-cluster access to them, the chart can create a
[NetworkPolicy](https://kubernetes.io/docs/concepts/services-networking/network-policies/)
for the operator pod:

```yaml
operatorDeployment:
  networkPolicy:
    enabled: true
    metricsIngress:
      - namespaceSelector:
          matchLabels:
            kubernetes.io/metadata.name: "monitoring"
```

When enabled, all ingress traffic to the operator pod is denied except:

- the health probe port, reachable from any source — kubelet probe traffic originates from
  the node and cannot be matched by pod or namespace selectors, and
- the metrics port, reachable only from the `NetworkPolicyPeer`(s) listed in
  `metricsIngress`. When the list is empty, ingress to the metrics port is denied, so make
  sure your metrics scraper is listed before enabling this in an environment that collects
  operator metrics.

Note that this requires a CNI plugin that enforces NetworkPolicy; on clusters without such
a plugin the policy is silently ignored. Egress traffic of the operator (Kubernetes API
server, DNS) is not restricted by this policy.

The legacy key `operatorDeployment.networkPolicy.enable` is deprecated in favor of `enabled`
and will be removed in chart `2.0.0` ([SPARK-59533](https://issues.apache.org/jira/browse/SPARK-59533)).
It is still honored: the NetworkPolicy is created when either key is `true`, so a stale
`enable: true` in a base values file wins over `enabled: false` and must be removed to turn
the feature off. The same rule applies to `operatorConfiguration.dynamicConfig.enable`.

## Exposing SparkCluster Worker Metrics

Every `SparkCluster` gets a generated worker `NetworkPolicy` that only admits ingress from pods
carrying the cluster label or the driver-role label, so a Prometheus scraper is locked out by
default. Opening the worker web UI port (`8081`) is not a safe fix: Spark's built-in
`PrometheusServlet` metrics endpoint is served by the same embedded HTTP server as the web UI, so
admitting that port to any source would expose the whole UI, not just metrics.

The recommended approach is to attach the community
[Prometheus JMX Exporter](https://github.com/prometheus/jmx_exporter)
(`jmx_prometheus_javaagent`) to the worker JVM as a `-javaagent`. The agent opens its own
dedicated HTTP port that serves Prometheus-format metrics, completely decoupled from the web UI
port. Setting this up takes four steps:

1. Bake the exporter jar into the Spark image used by the cluster:

   ```dockerfile
   FROM apache/spark:4.2.0
   ADD https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/1.0.1/jmx_prometheus_javaagent-1.0.1.jar \
       /opt/jmx_exporter/jmx_prometheus_javaagent.jar
   ```

2. Create a `ConfigMap` holding the exporter's mapping/rules config (which MBeans to expose and
   how to name them), and mount it into the worker container via a `volumes` / `volumeMounts`
   override under `workerSpec.statefulSetSpec.template.spec`:

   ```yaml
   apiVersion: v1
   kind: ConfigMap
   metadata:
     name: jmx-exporter-config
   data:
     jmx-exporter-config.yaml: |
       lowercaseOutputName: true
       rules:
         - pattern: ".*"
   ---
   apiVersion: spark.apache.org/v1
   kind: SparkCluster
   metadata:
     name: cluster-with-worker-metrics
   spec:
     workerSpec:
       statefulSetSpec:
         template:
           spec:
             volumes:
               - name: jmx-exporter-config
                 configMap:
                   name: jmx-exporter-config
             containers:
               - name: worker
                 volumeMounts:
                   - name: jmx-exporter-config
                     mountPath: /etc/metrics
   ```

3. Point the worker container at the agent via `SPARK_DAEMON_JAVA_OPTS`, and expose the agent's
   port as a `containerPort`. The operator sets `SPARK_WORKER_OPTS` itself, so a value there would
   be overwritten; `SPARK_DAEMON_JAVA_OPTS` is read by Spark's `SparkClassCommandBuilder` for the
   Worker and never touched by the operator:

   ```yaml
   spec:
     workerSpec:
       statefulSetSpec:
         template:
           spec:
             containers:
               - name: worker
                 env:
                   - name: SPARK_DAEMON_JAVA_OPTS
                     value: >-
                       -javaagent:/opt/jmx_exporter/jmx_prometheus_javaagent.jar=9404:/etc/metrics/jmx-exporter-config.yaml
                 ports:
                   - name: jmx-metrics
                     containerPort: 9404
   ```

   The image must have the agent jar pre-baked at the path given above — the stock
   `apache/spark` image does not include it, and a `-javaagent` pointing at a missing jar aborts
   JVM startup.

4. Set `workerSpec.networkPolicy.metricsPort` to the same port and list your scraper under
   `workerSpec.networkPolicy.metricsIngress`, so the operator's generated `NetworkPolicy` admits
   ingress on that port from those sources only, in addition to the existing cluster/driver label
   allow-list. This mirrors `operatorDeployment.networkPolicy.metricsIngress`
   ([above](#restricting-network-access-to-the-operator)) — `metricsIngress` takes the same
   [`NetworkPolicyPeer`](https://kubernetes.io/docs/reference/kubernetes-api/policy-resources/network-policy-v1/#NetworkPolicyPeer)
   entries:

   ```yaml
   spec:
     workerSpec:
       networkPolicy:
         metricsPort: 9404
         metricsIngress:
           - namespaceSelector:
               matchLabels:
                 kubernetes.io/metadata.name: "monitoring"
   ```

   Both fields are required for the rule to be generated: the port on its own would admit every
   source in the cluster, and the peers on their own would grant them every worker port. When
   either is missing, worker ingress stays exactly as restrictive as it is without these fields.
   The metrics port must not be the worker web UI port (`8081`); the operator rejects that
   combination because the UI and its metrics endpoint share the same embedded HTTP server.

See [examples/cluster-with-jmx-exporter.yaml](../examples/cluster-with-jmx-exporter.yaml) for a
walk-through of the full setup. It pulls the stock `apache/spark` image, so run it against an image
that has the exporter jar baked in before expecting any metrics to be served.

Master pods do not get a `NetworkPolicy` today, so nothing needs to change for masters to be
scrapable — the same javaagent-plus-`ConfigMap` approach applied under `masterSpec` is enough to
expose master metrics, with no equivalent of `networkPolicy.metricsPort` /
`networkPolicy.metricsIngress` needed.

## Operator Health(Liveness) Probe with Sentinel Resource

Learning
from [Apache Flink Operator](https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-main/docs/operations/health/#canary-resources),
a dummy spark application resource in any watched namespace can help Spark operator health
probe monitor.

Here is a Spark Sentinel resource example with the label `"spark.operator/sentinel": "true"`
and it will not result in creation of any other kubernetes resources. Controlled by
property `health.sentinel.resource.reconciliation.delay.seconds`, by default, the timeout to
reconcile the sentinel resources is 60 seconds. If the operator cannot reconcile these
resources within limited time, the operator health probe will return HTTP code 500 when kubelet
send the HTTP Get to the liveness endpoint, and the
kubelet will then kill the spark operator container and restart it.

```yaml
apiVersion: org.apache.spark/v1
kind: SparkApplication
metadata:
  name: spark-sentinel-resources
  labels:
    "spark.operator/sentinel": "true"
```

## Example

Install HelmChart at `us-west-1` and `us-west-2` namespaces.

```bash
helm install us-west-1 spark/spark-kubernetes-operator --create-namespace --namespace us-west-1 --set operatorRbac.clusterRole.name=spark-operator-clusterrole-us-west-1 --set operatorRbac.clusterRoleBinding.name=spark-operator-clusterrolebinding-us-west-1 --set workloadResources.clusterRole.name=spark-workload-clusterrole-us-west-1
```

```bash
helm install us-west-2 spark/spark-kubernetes-operator --create-namespace --namespace us-west-2 --set operatorRbac.clusterRole.name=spark-operator-clusterrole-us-west-2 --set operatorRbac.clusterRoleBinding.name=spark-operator-clusterrolebinding-us-west-2 --set workloadResources.clusterRole.name=spark-workload-clusterrole-us-west-2
```

Check installation.

```bash
$ helm list -A
NAME      NAMESPACE REVISION UPDATED                              STATUS   CHART                                APP VERSION
us-west-1 us-west-1 1        2026-05-06 10:00:00.000000 -0700 PDT deployed spark-kubernetes-operator-1.10.0-dev 1.2.0-SNAPSHOT
us-west-2 us-west-2 1        2026-05-06 10:00:03.000000 -0700 PDT deployed spark-kubernetes-operator-1.10.0-dev 1.2.0-SNAPSHOT
```

Launch `pi.yaml` at `us-west-1` and `us-west-2` namespaces.

```bash
kubectl apply -f https://apache.github.io/spark-kubernetes-operator/pi.yaml -n us-west-1
kubectl apply -f https://apache.github.io/spark-kubernetes-operator/pi.yaml -n us-west-2
```

```bash
$ kubectl get sparkapp -A
NAMESPACE   NAME   CURRENT STATE    AGE
us-west-1   pi     RunningHealthy   8s
us-west-2   pi     RunningHealthy   3s
```
