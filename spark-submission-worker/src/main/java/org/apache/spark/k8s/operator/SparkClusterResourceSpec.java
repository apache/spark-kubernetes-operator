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

import static org.apache.spark.k8s.operator.Constants.*;

import java.util.Map;
import java.util.Optional;

import io.fabric8.kubernetes.api.model.IntOrString;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.Service;
import io.fabric8.kubernetes.api.model.ServiceBuilder;
import io.fabric8.kubernetes.api.model.ServiceSpec;
import io.fabric8.kubernetes.api.model.apps.StatefulSet;
import io.fabric8.kubernetes.api.model.apps.StatefulSetBuilder;
import io.fabric8.kubernetes.api.model.apps.StatefulSetSpec;
import io.fabric8.kubernetes.api.model.autoscaling.v2.HorizontalPodAutoscaler;
import io.fabric8.kubernetes.api.model.autoscaling.v2.HorizontalPodAutoscalerBuilder;
import io.fabric8.kubernetes.api.model.autoscaling.v2.HorizontalPodAutoscalerSpec;
import io.fabric8.kubernetes.api.model.autoscaling.v2.HorizontalPodAutoscalerSpecBuilder;
import io.fabric8.kubernetes.api.model.autoscaling.v2.MetricSpecBuilder;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicy;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyBuilder;
import io.fabric8.kubernetes.api.model.policy.v1.PodDisruptionBudget;
import io.fabric8.kubernetes.api.model.policy.v1.PodDisruptionBudgetBuilder;
import lombok.Getter;

import org.apache.spark.SparkConf;
import org.apache.spark.deploy.k8s.Config;
import org.apache.spark.k8s.operator.spec.ClusterSpec;
import org.apache.spark.k8s.operator.spec.MasterSpec;
import org.apache.spark.k8s.operator.spec.WorkerNetworkPolicySpec;
import org.apache.spark.k8s.operator.spec.WorkerSpec;

/** Spark Cluster Resource Spec: Master Service, Master StatefulSet, Worker StatefulSet. */
public class SparkClusterResourceSpec {
  @Getter private final Service masterService;
  @Getter private final Service workerService;
  @Getter private final StatefulSet masterStatefulSet;
  @Getter private final StatefulSet workerStatefulSet;
  @Getter private final NetworkPolicy workerNetworkPolicy;
  @Getter private final Optional<HorizontalPodAutoscaler> horizontalPodAutoscaler;
  @Getter private final Optional<PodDisruptionBudget> podDisruptionBudget;

  /**
   * Constructs a new SparkClusterResourceSpec.
   *
   * @param cluster The SparkCluster object.
   * @param conf The SparkConf object.
   */
  public SparkClusterResourceSpec(SparkCluster cluster, SparkConf conf) {
    String clusterNamespace = cluster.getMetadata().getNamespace();
    String clusterName = cluster.getMetadata().getName();
    String scheduler = conf.get(Config.KUBERNETES_SCHEDULER_NAME().key(), "default-scheduler");
    String namespace = conf.get(Config.KUBERNETES_NAMESPACE().key(), clusterNamespace);
    String image = conf.get(Config.CONTAINER_IMAGE().key(), "apache/spark:4.3.0");
    ClusterSpec spec = cluster.getSpec();
    String version = spec.getRuntimeVersions().getSparkVersion();
    StringBuilder options = new StringBuilder();
    for (Map.Entry<String, String> e : conf.getAllAsJavaMap().entrySet()) {
      options.append(String.format("-D%s=\"%s\" ", e.getKey(), e.getValue()));
    }
    MasterSpec masterSpec = spec.getMasterSpec();
    WorkerSpec workerSpec = spec.getWorkerSpec();
    masterService =
        buildMasterService(
            clusterName,
            namespace,
            version,
            masterSpec.getServiceMetadata(),
            masterSpec.getServiceSpec());
    workerService =
        buildWorkerService(
            clusterName,
            namespace,
            version,
            workerSpec.getServiceMetadata(),
            workerSpec.getServiceSpec());
    masterStatefulSet =
        buildMasterStatefulSet(
            scheduler,
            clusterName,
            namespace,
            version,
            image,
            options.toString(),
            masterSpec.getStatefulSetMetadata(),
            masterSpec.getStatefulSetSpec());
    workerStatefulSet =
        buildWorkerStatefulSet(
            scheduler,
            clusterName,
            namespace,
            version,
            image,
            spec.getClusterTolerations().getInstanceConfig().getInitWorkers(),
            options.toString(),
            workerSpec.getStatefulSetMetadata(),
            workerSpec.getStatefulSetSpec());
    horizontalPodAutoscaler = buildHorizontalPodAutoscaler(clusterName, namespace, spec);
    podDisruptionBudget = buildPodDisruptionBudget(clusterName, namespace, spec);
    workerNetworkPolicy = buildWorkerNetworkPolicy(clusterName, namespace, workerSpec);
  }

  /**
   * Builds a Kubernetes Service for the Spark master.
   *
   * @param name The name of the cluster.
   * @param namespace The namespace of the cluster.
   * @param version The Spark version.
   * @param metadata The ObjectMeta for the service.
   * @param serviceSpec The ServiceSpec for the service.
   * @return A Service object for the master.
   */
  private static Service buildMasterService(
      String name, String namespace, String version, ObjectMeta metadata, ServiceSpec serviceSpec) {
    return new ServiceBuilder()
        .withNewMetadataLike(metadata)
        .withName(getMasterServiceName(name))
        .addToLabels(LABEL_SPARK_ROLE_NAME, LABEL_SPARK_ROLE_MASTER_VALUE)
        .addToLabels(LABEL_SPARK_VERSION_NAME, version)
        .withNamespace(namespace)
        .endMetadata()
        .withNewSpecLike(serviceSpec)
        .withClusterIP("None")
        .addToSelector(Map.of(LABEL_SPARK_CLUSTER_NAME, name))
        .addToSelector(
            Map.of(LABEL_SPARK_ROLE_NAME, LABEL_SPARK_ROLE_MASTER_VALUE))
        .addNewPort()
        .withName("web")
        .withPort(8080)
        .withNewTargetPort("web")
        .endPort()
        .addNewPort()
        .withName("spark")
        .withPort(7077)
        .withNewTargetPort("spark")
        .endPort()
        .addNewPort()
        .withName("rest")
        .withPort(6066)
        .withNewTargetPort("rest")
        .endPort()
        .endSpec()
        .build();
  }

  /**
   * Builds a Kubernetes Service for the Spark workers.
   *
   * @param name The name of the cluster.
   * @param namespace The namespace of the cluster.
   * @param version The Spark version.
   * @param metadata The ObjectMeta for the service.
   * @param serviceSpec The ServiceSpec for the service.
   * @return A Service object for the workers.
   */
  private static Service buildWorkerService(
      String name, String namespace, String version, ObjectMeta metadata, ServiceSpec serviceSpec) {
    return new ServiceBuilder()
        .withNewMetadataLike(metadata)
        .withName(getWorkerServiceName(name))
        .addToLabels(LABEL_SPARK_ROLE_NAME, LABEL_SPARK_ROLE_WORKER_VALUE)
        .addToLabels(LABEL_SPARK_VERSION_NAME, version)
        .withNamespace(namespace)
        .endMetadata()
        .withNewSpecLike(serviceSpec)
        .withClusterIP("None")
        .addToSelector(Map.of(LABEL_SPARK_CLUSTER_NAME, name))
        .addToSelector(
            Map.of(LABEL_SPARK_ROLE_NAME, LABEL_SPARK_ROLE_WORKER_VALUE))
        .addNewPort()
        .withName("web")
        .withPort(8081)
        .withNewTargetPort("web")
        .endPort()
        .endSpec()
        .build();
  }

  /**
   * Builds a Kubernetes StatefulSet for the Spark master.
   *
   * @param scheduler The scheduler name.
   * @param name The name of the cluster.
   * @param namespace The namespace of the cluster.
   * @param version The Spark version.
   * @param image The container image.
   * @param options Spark options string.
   * @param objectMeta The ObjectMeta for the StatefulSet.
   * @param statefulSetSpec The StatefulSetSpec for the StatefulSet.
   * @return A StatefulSet object for the master.
   */
  private static StatefulSet buildMasterStatefulSet(
      String scheduler,
      String name,
      String namespace,
      String version,
      String image,
      String options,
      ObjectMeta objectMeta,
      StatefulSetSpec statefulSetSpec) {
    var partialStatefulSet =
        new StatefulSetBuilder()
            .withNewMetadataLike(objectMeta)
            .withName(getMasterStatefulSetName(name))
            .addToLabels(LABEL_SPARK_ROLE_NAME, LABEL_SPARK_ROLE_MASTER_VALUE)
            .addToLabels(LABEL_SPARK_VERSION_NAME, version)
            .withNamespace(namespace)
            .endMetadata()
            .withNewSpecLike(statefulSetSpec)
            .withPodManagementPolicy("Parallel")
            .withReplicas(1)
            .editOrNewSelector()
            .addToMatchLabels(LABEL_SPARK_ROLE_NAME, LABEL_SPARK_ROLE_MASTER_VALUE)
            .endSelector()
            .editOrNewTemplate()
            .editOrNewMetadata()
            .addToLabels(LABEL_SPARK_ROLE_NAME, LABEL_SPARK_ROLE_MASTER_VALUE)
            .addToLabels(LABEL_SPARK_CLUSTER_NAME, name)
            .addToLabels(LABEL_SPARK_VERSION_NAME, version)
            .endMetadata()
            .editOrNewSpec()
            .withSchedulerName(scheduler);
    if (!partialStatefulSet.hasTerminationGracePeriodSeconds()) {
      partialStatefulSet = partialStatefulSet.withTerminationGracePeriodSeconds(0L);
    }
    if (!partialStatefulSet.hasMatchingContainer(p -> "master".equals(p.getName()))) {
      partialStatefulSet = partialStatefulSet.addNewContainer().withName("master").endContainer();
    }
    return partialStatefulSet
        .editMatchingContainer(p -> "master".equals(p.getName()))
        .withImage(image)
        .addNewEnv()
        .withName("SPARK_MASTER_OPTS")
        .withValue(options)
        .endEnv()
        .addToCommand("bash")
        .addToArgs(
            "-c",
            "/opt/spark/sbin/start-master.sh && while /opt/spark/sbin/spark-daemon.sh status "
                + "org.apache.spark.deploy.master.Master 1; do sleep 1; done")
        .addNewPort()
        .withName("web")
        .withContainerPort(8080)
        .endPort()
        .addNewPort()
        .withName("spark")
        .withContainerPort(7077)
        .endPort()
        .addNewPort()
        .withName("rest")
        .withContainerPort(6066)
        .endPort()
        .endContainer()
        .endSpec()
        .endTemplate()
        .endSpec()
        .build();
  }

  /**
   * Builds a Kubernetes StatefulSet for the Spark workers.
   *
   * @param scheduler The scheduler name.
   * @param name The name of the cluster.
   * @param namespace The namespace of the cluster.
   * @param version The Spark version.
   * @param image The container image.
   * @param initWorkers The initial number of workers.
   * @param options Spark options string.
   * @param metadata The ObjectMeta for the StatefulSet.
   * @param statefulSetSpec The StatefulSetSpec for the StatefulSet.
   * @return A StatefulSet object for the workers.
   */
  private static StatefulSet buildWorkerStatefulSet(
      String scheduler,
      String name,
      String namespace,
      String version,
      String image,
      int initWorkers,
      String options,
      ObjectMeta metadata,
      StatefulSetSpec statefulSetSpec) {
    var partialStatefulSet =
        new StatefulSetBuilder()
            .withNewMetadataLike(metadata)
            .withName(getWorkerStatefulSetName(name))
            .addToLabels(LABEL_SPARK_ROLE_NAME, LABEL_SPARK_ROLE_WORKER_VALUE)
            .addToLabels(LABEL_SPARK_VERSION_NAME, version)
            .withNamespace(namespace)
            .endMetadata()
            .withNewSpecLike(statefulSetSpec)
            .withPodManagementPolicy("Parallel")
            .withReplicas(initWorkers)
            .withServiceName(name + "-worker-svc")
            .editOrNewSelector()
            .addToMatchLabels(LABEL_SPARK_ROLE_NAME, LABEL_SPARK_ROLE_WORKER_VALUE)
            .endSelector()
            .editOrNewTemplate()
            .editOrNewMetadata()
            .addToLabels(LABEL_SPARK_ROLE_NAME, LABEL_SPARK_ROLE_WORKER_VALUE)
            .addToLabels(LABEL_SPARK_CLUSTER_NAME, name)
            .addToLabels(LABEL_SPARK_VERSION_NAME, version)
            .endMetadata()
            .editOrNewSpec()
            .withSchedulerName(scheduler)
            .editOrNewDnsConfig()
            .addToSearches(String.format("%s-worker-svc.%s.svc.cluster.local", name, namespace))
            .endDnsConfig();
    if (!partialStatefulSet.hasTerminationGracePeriodSeconds()) {
      partialStatefulSet = partialStatefulSet.withTerminationGracePeriodSeconds(0L);
    }
    if (!partialStatefulSet.hasMatchingContainer(p -> "worker".equals(p.getName()))) {
      partialStatefulSet = partialStatefulSet.addNewContainer().withName("worker").endContainer();
    }
    return partialStatefulSet
        .editMatchingContainer(p -> "worker".equals(p.getName()))
        .withImage(image)
        .addNewEnv()
        .withName("SPARK_LOG_DIR")
        .withValue("/opt/spark/work/logs")
        .endEnv()
        .addNewEnv()
        .withName("SPARK_WORKER_OPTS")
        .withValue(options)
        .endEnv()
        .addToCommand("bash")
        .addToArgs(
            "-c",
            "/opt/spark/sbin/start-worker.sh spark://"
                + name
                + "-master-svc:7077 && while /opt/spark/sbin/spark-daemon.sh status "
                + "org.apache.spark.deploy.worker.Worker 1; do sleep 1; done")
        .addNewPort()
        .withName("web")
        .withContainerPort(8081)
        .endPort()
        .endContainer()
        .endSpec()
        .endTemplate()
        .endSpec()
        .build();
  }

  /**
   * Returns the name of the StatefulSet of the Spark master, which does not depend on the spec.
   *
   * @param clusterName The name of the cluster.
   * @return The name of the master StatefulSet.
   */
  public static String getMasterStatefulSetName(String clusterName) {
    return clusterName + "-master";
  }

  /**
   * Returns the name of the StatefulSet of the Spark workers, which does not depend on the spec.
   *
   * @param clusterName The name of the cluster.
   * @return The name of the worker StatefulSet.
   */
  public static String getWorkerStatefulSetName(String clusterName) {
    return clusterName + "-worker";
  }

  /**
   * Returns the name of the Service of the Spark master, which does not depend on the spec.
   *
   * @param clusterName The name of the cluster.
   * @return The name of the master Service.
   */
  public static String getMasterServiceName(String clusterName) {
    return clusterName + "-master-svc";
  }

  /**
   * Returns the name of the Service of the Spark workers, which does not depend on the spec.
   *
   * @param clusterName The name of the cluster.
   * @return The name of the worker Service.
   */
  public static String getWorkerServiceName(String clusterName) {
    return clusterName + "-worker-svc";
  }

  /**
   * Returns the name of the NetworkPolicy of the Spark workers, which does not depend on the spec.
   *
   * @param clusterName The name of the cluster.
   * @return The name of the worker NetworkPolicy.
   */
  public static String getWorkerNetworkPolicyName(String clusterName) {
    return clusterName + "-worker";
  }

  /**
   * Returns the name of the HorizontalPodAutoscaler of the Spark workers, which does not depend on
   * whether the current spec asks for one.
   *
   * @param clusterName The name of the cluster.
   * @return The name of the HorizontalPodAutoscaler.
   */
  public static String getWorkerHorizontalPodAutoscalerName(String clusterName) {
    return clusterName + "-worker-hpa";
  }

  /**
   * Returns the name of the PodDisruptionBudget of the Spark workers, which does not depend on
   * whether the current spec asks for one.
   *
   * @param clusterName The name of the cluster.
   * @return The name of the PodDisruptionBudget.
   */
  public static String getWorkerPodDisruptionBudgetName(String clusterName) {
    return clusterName + "-worker-pdb";
  }

  /**
   * Builds a Kubernetes HorizontalPodAutoscaler for the Spark workers.
   *
   * @param clusterName The name of the cluster.
   * @param namespace The namespace of the cluster.
   * @param spec The ClusterSpec for the cluster.
   * @return An Optional containing a HorizontalPodAutoscaler object, or empty if HPA is disabled.
   */
  private static Optional<HorizontalPodAutoscaler> buildHorizontalPodAutoscaler(
      String clusterName, String namespace, ClusterSpec spec) {
    var instanceConfig = spec.getClusterTolerations().getInstanceConfig();
    if (instanceConfig.getMinWorkers() >= instanceConfig.getMaxWorkers()) {
      return Optional.empty();
    }
    HorizontalPodAutoscalerSpec horizontalPodAutoscalerSpec;
    if (spec.getWorkerSpec().getHorizontalPodAutoscalerSpec() != null) {
      horizontalPodAutoscalerSpec = spec.getWorkerSpec().getHorizontalPodAutoscalerSpec();
    } else {
      horizontalPodAutoscalerSpec =
          new HorizontalPodAutoscalerSpecBuilder()
              .addToMetrics(
                  new MetricSpecBuilder()
                      .withType("ContainerResource")
                      .withNewContainerResource()
                      .withName("cpu")
                      .withContainer("worker")
                      .withNewTarget()
                      .withType("Utilization")
                      .withAverageUtilization(30)
                      .endTarget()
                      .endContainerResource()
                      .build())
              .withNewBehavior()
              .withNewScaleUp()
              .addNewPolicy()
              .withType("Pods")
              .withValue(1)
              .withPeriodSeconds(60)
              .endPolicy()
              .endScaleUp()
              .withNewScaleDown()
              .addNewPolicy()
              .withType("Pods")
              .withValue(1)
              .withPeriodSeconds(600)
              .endPolicy()
              .endScaleDown()
              .endBehavior()
              .build();
    }
    return Optional.of(
        new HorizontalPodAutoscalerBuilder()
            .withNewMetadata()
            .withNamespace(namespace)
            .withName(getWorkerHorizontalPodAutoscalerName(clusterName))
            .addToLabels(LABEL_SPARK_VERSION_NAME, spec.getRuntimeVersions().getSparkVersion())
            .endMetadata()
            .withNewSpecLike(horizontalPodAutoscalerSpec)
            .withNewScaleTargetRef()
            .withApiVersion("apps/v1")
            .withKind("StatefulSet")
            .withName(getWorkerStatefulSetName(clusterName))
            .endScaleTargetRef()
            .withMinReplicas(instanceConfig.getMinWorkers())
            .withMaxReplicas(instanceConfig.getMaxWorkers())
            .endSpec()
            .build());
  }

  /**
   * Builds a PodDisruptionBudget for the Spark workers.
   *
   * @param clusterName The name of the cluster.
   * @param namespace The namespace of the cluster.
   * @param spec The ClusterSpec for the cluster.
   * @return An Optional containing a PodDisruptionBudget object, or empty if minWorkers < 1.
   */
  private static Optional<PodDisruptionBudget> buildPodDisruptionBudget(
      String clusterName, String namespace, ClusterSpec spec) {
    if (spec.getClusterTolerations().getInstanceConfig().getMinWorkers() < 1) {
      return Optional.empty();
    }
    return Optional.of(
        new PodDisruptionBudgetBuilder()
            .withNewMetadata()
            .withName(getWorkerPodDisruptionBudgetName(clusterName))
            .withNamespace(namespace)
            .addToLabels(LABEL_SPARK_VERSION_NAME, spec.getRuntimeVersions().getSparkVersion())
            .endMetadata()
            .withNewSpec()
            .withNewMinAvailable(1)
            .withNewSelector()
            .addToMatchLabels(
                Map.of(
                    LABEL_SPARK_CLUSTER_NAME,
                    clusterName,
                    LABEL_SPARK_ROLE_NAME,
                    LABEL_SPARK_ROLE_WORKER_VALUE))
            .endSelector()
            .endSpec()
            .build());
  }

  /**
   * Builds the NetworkPolicy for the SparkCluster.
   *
   * <p>Ingress is allowed from the cluster's own pods and from driver pods in the same namespace.
   * Drivers are admitted because a SparkApplication attaching to this cluster is a separate
   * resource and does not carry the cluster label, yet the driver must reach the executors' block
   * manager to fetch task results larger than {@code spark.task.maxDirectResultSize}.
   *
   * <p>If both {@link WorkerNetworkPolicySpec#getMetricsPort()} and {@link
   * WorkerNetworkPolicySpec#getMetricsIngress()} are set, a separate rule admits the listed peers
   * on that port only. Both are required: the port alone would open the endpoint to every source in
   * the cluster, and the peers alone would grant them every port. The worker web UI port is
   * deliberately not usable as the metrics port: it is served by the same embedded HTTP server as
   * the UI itself, so admitting it would also expose the full UI, not just a metrics endpoint. A
   * dedicated metrics port (e.g. a JMX-to-Prometheus exporter agent) keeps metrics scraping
   * separate from the UI.
   *
   * @param clusterName The name of the SparkCluster.
   * @param namespace The namespace of the SparkApplication.
   * @param workerSpec The WorkerSpec, used to look up the optional metrics port and its peers.
   * @return A NetworkPolicy object.
   * @throws IllegalArgumentException if a metrics ingress rule is requested on the worker web UI
   *     port.
   */
  private NetworkPolicy buildWorkerNetworkPolicy(
      String clusterName, String namespace, WorkerSpec workerSpec) {
    var builder =
        new NetworkPolicyBuilder()
            .withNewMetadata()
            .withName(getWorkerNetworkPolicyName(clusterName))
            .withNamespace(namespace)
            .addToLabels(LABEL_SPARK_CLUSTER_NAME, clusterName)
            .endMetadata()
            .withNewSpec()
            .withNewPodSelector()
            .addToMatchLabels(LABEL_SPARK_ROLE_NAME, LABEL_SPARK_ROLE_WORKER_VALUE)
            .addToMatchLabels(LABEL_SPARK_CLUSTER_NAME, clusterName)
            .endPodSelector()
            .addNewIngress()
            .addNewFrom()
            .withNewPodSelector()
            .addToMatchLabels(LABEL_SPARK_CLUSTER_NAME, clusterName)
            .endPodSelector()
            .endFrom()
            .addNewFrom()
            .withNewPodSelector()
            .addToMatchLabels(LABEL_SPARK_ROLE_NAME, LABEL_SPARK_ROLE_DRIVER_VALUE)
            .endPodSelector()
            .endFrom()
            .endIngress();
    WorkerNetworkPolicySpec networkPolicy = workerSpec.getNetworkPolicy();
    if (networkPolicy != null
        && networkPolicy.getMetricsPort() != null
        && networkPolicy.getMetricsIngress() != null
        && !networkPolicy.getMetricsIngress().isEmpty()) {
      if (networkPolicy.getMetricsPort() == 8081) {
        throw new IllegalArgumentException(
            "workerSpec.networkPolicy.metricsPort must not be the worker web UI port (8081)");
      }
      builder =
          builder
              .addNewIngress()
              .withFrom(networkPolicy.getMetricsIngress())
              .addNewPort()
              .withPort(new IntOrString(networkPolicy.getMetricsPort()))
              .withProtocol("TCP")
              .endPort()
              .endIngress();
    }
    return builder.endSpec().build();
  }
}
