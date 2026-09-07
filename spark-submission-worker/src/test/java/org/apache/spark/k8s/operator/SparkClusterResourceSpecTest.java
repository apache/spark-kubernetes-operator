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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import io.fabric8.kubernetes.api.model.IntOrString;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.api.model.PodDNSConfig;
import io.fabric8.kubernetes.api.model.Service;
import io.fabric8.kubernetes.api.model.ServiceSpec;
import io.fabric8.kubernetes.api.model.ServiceSpecBuilder;
import io.fabric8.kubernetes.api.model.apps.StatefulSet;
import io.fabric8.kubernetes.api.model.apps.StatefulSetSpec;
import io.fabric8.kubernetes.api.model.apps.StatefulSetSpecBuilder;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicy;
import io.fabric8.kubernetes.api.model.networking.v1.NetworkPolicyPeerBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.apache.spark.SparkConf;
import org.apache.spark.k8s.operator.spec.ClusterSpec;
import org.apache.spark.k8s.operator.spec.ClusterTolerations;
import org.apache.spark.k8s.operator.spec.MasterSpec;
import org.apache.spark.k8s.operator.spec.RuntimeVersions;
import org.apache.spark.k8s.operator.spec.WorkerInstanceConfig;
import org.apache.spark.k8s.operator.spec.WorkerNetworkPolicySpec;
import org.apache.spark.k8s.operator.spec.WorkerSpec;

class SparkClusterResourceSpecTest {
  SparkCluster cluster;
  ObjectMeta objectMeta;
  ClusterSpec clusterSpec;
  StatefulSetSpec statefulSetSpec;
  ServiceSpec serviceSpec;
  MasterSpec masterSpec;
  WorkerSpec workerSpec;
  RuntimeVersions runtimeVersions = new RuntimeVersions();
  SparkConf sparkConf = new SparkConf().set("spark.kubernetes.namespace", "other-namespace");
  ClusterTolerations clusterTolerations = new ClusterTolerations();
  static final String VERSION = "dev";

  @BeforeEach
  void setUp() {
    cluster = mock(SparkCluster.class);
    objectMeta = mock(ObjectMeta.class);
    clusterSpec = mock(ClusterSpec.class);
    serviceSpec = mock(ServiceSpec.class);
    masterSpec = mock(MasterSpec.class);
    workerSpec = mock(WorkerSpec.class);
    statefulSetSpec = mock(StatefulSetSpec.class);
    when(cluster.getMetadata()).thenReturn(objectMeta);
    when(cluster.getSpec()).thenReturn(clusterSpec);
    when(objectMeta.getNamespace()).thenReturn("my-namespace");
    when(objectMeta.getName()).thenReturn("cluster-name");
    when(clusterSpec.getClusterTolerations()).thenReturn(clusterTolerations);
    when(clusterSpec.getMasterSpec()).thenReturn(masterSpec);
    when(clusterSpec.getWorkerSpec()).thenReturn(workerSpec);
    when(clusterSpec.getRuntimeVersions()).thenReturn(runtimeVersions);
    runtimeVersions.setSparkVersion(VERSION);
    when(masterSpec.getStatefulSetSpec()).thenReturn(statefulSetSpec);
    when(masterSpec.getStatefulSetMetadata()).thenReturn(objectMeta);
    when(masterSpec.getServiceSpec()).thenReturn(serviceSpec);
    when(masterSpec.getServiceMetadata()).thenReturn(objectMeta);
    when(workerSpec.getStatefulSetSpec()).thenReturn(statefulSetSpec);
    when(workerSpec.getStatefulSetMetadata()).thenReturn(objectMeta);
    when(workerSpec.getServiceSpec()).thenReturn(serviceSpec);
    when(workerSpec.getServiceMetadata()).thenReturn(objectMeta);
    // Mockito defaults the network policy to null, matching an unset workerSpec.networkPolicy.
    when(workerSpec.getNetworkPolicy()).thenReturn(null);
  }

  @Test
  void testMasterService() {
    Service service1 = new SparkClusterResourceSpec(cluster, new SparkConf()).getMasterService();
    assertEquals("my-namespace", service1.getMetadata().getNamespace());
    assertEquals("cluster-name-master-svc", service1.getMetadata().getName());
    assertEquals(VERSION, service1.getMetadata().getLabels().get(LABEL_SPARK_VERSION_NAME));

    Service service2 = new SparkClusterResourceSpec(cluster, sparkConf).getMasterService();
    assertEquals("other-namespace", service2.getMetadata().getNamespace());
    assertEquals(VERSION, service1.getMetadata().getLabels().get(LABEL_SPARK_VERSION_NAME));
  }

  @Test
  void testWorkerService() {
    Service service1 = new SparkClusterResourceSpec(cluster, new SparkConf()).getWorkerService();
    assertEquals("my-namespace", service1.getMetadata().getNamespace());
    assertEquals("cluster-name-worker-svc", service1.getMetadata().getName());
    assertEquals(VERSION, service1.getMetadata().getLabels().get(LABEL_SPARK_VERSION_NAME));

    Service service2 = new SparkClusterResourceSpec(cluster, sparkConf).getMasterService();
    assertEquals("other-namespace", service2.getMetadata().getNamespace());
  }

  @Test
  void testWorkerServiceWithTemplate() {
    ObjectMeta objectMeta1 =
        new ObjectMetaBuilder()
            .withNamespace("foo")
            .withName("bar")
            .addToLabels("foo", "bar")
            .build();
    ServiceSpec serviceSpec1 = new ServiceSpecBuilder().withExternalName("foo").build();
    WorkerSpec workerSpec1 = mock(WorkerSpec.class);
    when(workerSpec1.getServiceSpec()).thenReturn(serviceSpec1);
    when(workerSpec1.getServiceMetadata()).thenReturn(objectMeta1);
    when(clusterSpec.getWorkerSpec()).thenReturn(workerSpec1);

    Service service1 = new SparkClusterResourceSpec(cluster, new SparkConf()).getWorkerService();
    assertEquals("my-namespace", service1.getMetadata().getNamespace());
    assertEquals("cluster-name-worker-svc", service1.getMetadata().getName());
    assertEquals("bar", service1.getMetadata().getLabels().get("foo"));
    assertEquals(VERSION, service1.getMetadata().getLabels().get(LABEL_SPARK_VERSION_NAME));
    assertEquals("foo", service1.getSpec().getExternalName());
    assertEquals(
        Map.of(
            LABEL_SPARK_CLUSTER_NAME,
            "cluster-name",
            LABEL_SPARK_ROLE_NAME,
            LABEL_SPARK_ROLE_WORKER_VALUE),
        service1.getSpec().getSelector());
  }

  @Test
  void testMasterServiceWithTemplate() {
    ObjectMeta objectMeta1 =
        new ObjectMetaBuilder()
            .withNamespace("foo")
            .withName("bar")
            .addToLabels("foo", "bar")
            .build();
    ServiceSpec serviceSpec1 = new ServiceSpecBuilder().withExternalName("foo").build();
    MasterSpec masterSpec1 = mock(MasterSpec.class);
    when(masterSpec1.getServiceSpec()).thenReturn(serviceSpec1);
    when(masterSpec1.getServiceMetadata()).thenReturn(objectMeta1);
    when(clusterSpec.getMasterSpec()).thenReturn(masterSpec1);

    Service service1 = new SparkClusterResourceSpec(cluster, new SparkConf()).getMasterService();
    assertEquals("my-namespace", service1.getMetadata().getNamespace());
    assertEquals("cluster-name-master-svc", service1.getMetadata().getName());
    assertEquals("bar", service1.getMetadata().getLabels().get("foo"));
    assertEquals(VERSION, service1.getMetadata().getLabels().get(LABEL_SPARK_VERSION_NAME));
    assertEquals("foo", service1.getSpec().getExternalName());
    assertEquals(
        Map.of(
            LABEL_SPARK_CLUSTER_NAME,
            "cluster-name",
            LABEL_SPARK_ROLE_NAME,
            LABEL_SPARK_ROLE_MASTER_VALUE),
        service1.getSpec().getSelector());
  }

  @Test
  void testMasterStatefulSet() {
    SparkClusterResourceSpec spec1 = new SparkClusterResourceSpec(cluster, new SparkConf());
    StatefulSet statefulSet1 = spec1.getMasterStatefulSet();
    assertEquals("my-namespace", statefulSet1.getMetadata().getNamespace());
    assertEquals("cluster-name-master", statefulSet1.getMetadata().getName());
    assertEquals(VERSION, statefulSet1.getMetadata().getLabels().get(LABEL_SPARK_VERSION_NAME));
    assertEquals(
        VERSION,
        statefulSet1
            .getSpec()
            .getTemplate()
            .getMetadata()
            .getLabels()
            .get(LABEL_SPARK_VERSION_NAME));

    SparkClusterResourceSpec spec2 = new SparkClusterResourceSpec(cluster, sparkConf);
    StatefulSet statefulSet2 = spec2.getMasterStatefulSet();
    assertEquals("other-namespace", statefulSet2.getMetadata().getNamespace());
    assertEquals(
        "cluster-name",
        statefulSet2
            .getSpec()
            .getTemplate()
            .getMetadata()
            .getLabels()
            .get(LABEL_SPARK_CLUSTER_NAME));
    assertEquals(
        LABEL_SPARK_ROLE_MASTER_VALUE,
        statefulSet2.getSpec().getTemplate().getMetadata().getLabels().get(LABEL_SPARK_ROLE_NAME));
  }

  @Test
  void testMasterStatefulSetWithTemplate() {
    ObjectMeta objectMeta1 =
        new ObjectMetaBuilder()
            .withNamespace("foo")
            .withName("bar")
            .addToLabels("foo", "bar")
            .build();
    StatefulSetSpec statefulSetSpec1 =
        new StatefulSetSpecBuilder()
            .withNewTemplate()
            .withNewSpec()
            .addNewInitContainer()
            .withName("init-foo")
            .endInitContainer()
            .addNewContainer()
            .withName("sidecar-foo")
            .endContainer()
            .endSpec()
            .endTemplate()
            .build();
    MasterSpec masterSpec1 = mock(MasterSpec.class);
    when(masterSpec1.getStatefulSetMetadata()).thenReturn(objectMeta1);
    when(masterSpec1.getStatefulSetSpec()).thenReturn(statefulSetSpec1);
    when(clusterSpec.getMasterSpec()).thenReturn(masterSpec1);
    SparkClusterResourceSpec spec1 = new SparkClusterResourceSpec(cluster, new SparkConf());
    StatefulSet statefulSet1 = spec1.getMasterStatefulSet();
    assertEquals("my-namespace", statefulSet1.getMetadata().getNamespace());
    assertEquals("cluster-name-master", statefulSet1.getMetadata().getName());
    assertEquals("bar", statefulSet1.getMetadata().getLabels().get("foo"));
    assertEquals(VERSION, statefulSet1.getMetadata().getLabels().get(LABEL_SPARK_VERSION_NAME));
    assertEquals(1, statefulSet1.getSpec().getTemplate().getSpec().getInitContainers().size());
    assertEquals(2, statefulSet1.getSpec().getTemplate().getSpec().getContainers().size());
    assertEquals(
        VERSION,
        statefulSet1
            .getSpec()
            .getTemplate()
            .getMetadata()
            .getLabels()
            .get(LABEL_SPARK_VERSION_NAME));
  }

  @Test
  void testWorkerStatefulSet() {
    SparkClusterResourceSpec spec = new SparkClusterResourceSpec(cluster, new SparkConf());
    StatefulSet statefulSet = spec.getWorkerStatefulSet();
    assertEquals("my-namespace", statefulSet.getMetadata().getNamespace());
    assertEquals("cluster-name-worker", statefulSet.getMetadata().getName());
    assertEquals(VERSION, statefulSet.getMetadata().getLabels().get(LABEL_SPARK_VERSION_NAME));
    assertEquals(
        VERSION,
        statefulSet
            .getSpec()
            .getTemplate()
            .getMetadata()
            .getLabels()
            .get(LABEL_SPARK_VERSION_NAME));

    SparkClusterResourceSpec spec2 = new SparkClusterResourceSpec(cluster, sparkConf);
    StatefulSet statefulSet2 = spec2.getWorkerStatefulSet();
    assertEquals("other-namespace", statefulSet2.getMetadata().getNamespace());
    assertEquals(
        "cluster-name",
        statefulSet2
            .getSpec()
            .getTemplate()
            .getMetadata()
            .getLabels()
            .get(LABEL_SPARK_CLUSTER_NAME));
    assertEquals(
        LABEL_SPARK_ROLE_WORKER_VALUE,
        statefulSet2.getSpec().getTemplate().getMetadata().getLabels().get(LABEL_SPARK_ROLE_NAME));
  }

  @Test
  void testWorkerStatefulSetWithTemplate() {
    ObjectMeta objectMeta1 =
        new ObjectMetaBuilder()
            .withNamespace("foo")
            .withName("bar")
            .addToLabels("foo", "bar")
            .build();
    StatefulSetSpec statefulSetSpec1 =
        new StatefulSetSpecBuilder()
            .withNewTemplate()
            .withNewSpec()
            .addNewInitContainer()
            .withName("init-foo")
            .endInitContainer()
            .addNewContainer()
            .withName("sidecar-foo")
            .endContainer()
            .endSpec()
            .endTemplate()
            .build();
    WorkerSpec workerSpec1 = mock(WorkerSpec.class);
    when(workerSpec1.getStatefulSetMetadata()).thenReturn(objectMeta1);
    when(workerSpec1.getStatefulSetSpec()).thenReturn(statefulSetSpec1);
    when(clusterSpec.getWorkerSpec()).thenReturn(workerSpec1);
    SparkClusterResourceSpec spec = new SparkClusterResourceSpec(cluster, new SparkConf());
    StatefulSet statefulSet = spec.getWorkerStatefulSet();
    assertEquals("my-namespace", statefulSet.getMetadata().getNamespace());
    assertEquals("cluster-name-worker", statefulSet.getMetadata().getName());
    assertEquals(VERSION, statefulSet.getMetadata().getLabels().get(LABEL_SPARK_VERSION_NAME));
    assertEquals(
        VERSION,
        statefulSet
            .getSpec()
            .getTemplate()
            .getMetadata()
            .getLabels()
            .get(LABEL_SPARK_VERSION_NAME));
  }

  @Test
  void testDefaultTerminationGracePeriodSeconds() {
    SparkClusterResourceSpec spec = new SparkClusterResourceSpec(cluster, new SparkConf());
    assertEquals(
        0L,
        spec.getMasterStatefulSet().getSpec().getTemplate().getSpec()
            .getTerminationGracePeriodSeconds());
    assertEquals(
        0L,
        spec.getWorkerStatefulSet().getSpec().getTemplate().getSpec()
            .getTerminationGracePeriodSeconds());
  }

  @Test
  void testUserSpecifiedTerminationGracePeriodSeconds() {
    StatefulSetSpec statefulSetSpec1 =
        new StatefulSetSpecBuilder()
            .withNewTemplate()
            .withNewSpec()
            .withTerminationGracePeriodSeconds(60L)
            .endSpec()
            .endTemplate()
            .build();
    when(masterSpec.getStatefulSetSpec()).thenReturn(statefulSetSpec1);
    when(workerSpec.getStatefulSetSpec()).thenReturn(statefulSetSpec1);
    SparkClusterResourceSpec spec = new SparkClusterResourceSpec(cluster, new SparkConf());
    assertEquals(
        60L,
        spec.getMasterStatefulSet().getSpec().getTemplate().getSpec()
            .getTerminationGracePeriodSeconds());
    assertEquals(
        60L,
        spec.getWorkerStatefulSet().getSpec().getTemplate().getSpec()
            .getTerminationGracePeriodSeconds());
  }

  @Test
  void testWorkerDnsConfig() {
    String workerSearch = "cluster-name-worker-svc.my-namespace.svc.cluster.local";
    StatefulSet statefulSet =
        new SparkClusterResourceSpec(cluster, new SparkConf()).getWorkerStatefulSet();
    assertEquals(
        List.of(workerSearch),
        statefulSet.getSpec().getTemplate().getSpec().getDnsConfig().getSearches());

    StatefulSetSpec statefulSetSpec1 =
        new StatefulSetSpecBuilder()
            .withNewTemplate()
            .withNewSpec()
            .withNewDnsConfig()
            .withNameservers("my.nameserver")
            .withSearches("my.search.domain")
            .endDnsConfig()
            .endSpec()
            .endTemplate()
            .build();
    when(workerSpec.getStatefulSetSpec()).thenReturn(statefulSetSpec1);
    StatefulSet statefulSet2 =
        new SparkClusterResourceSpec(cluster, new SparkConf()).getWorkerStatefulSet();
    PodDNSConfig dnsConfig = statefulSet2.getSpec().getTemplate().getSpec().getDnsConfig();
    assertEquals(List.of("my.nameserver"), dnsConfig.getNameservers());
    assertEquals(List.of("my.search.domain", workerSearch), dnsConfig.getSearches());
  }

  @Test
  void testWorkerNetworkPolicy() {
    SparkClusterResourceSpec spec = new SparkClusterResourceSpec(cluster, new SparkConf());
    NetworkPolicy policy = spec.getWorkerNetworkPolicy();
    assertEquals("my-namespace", policy.getMetadata().getNamespace());
    assertEquals("cluster-name-worker", policy.getMetadata().getName());
    var expected = Map.of(
        LABEL_SPARK_ROLE_NAME, LABEL_SPARK_ROLE_WORKER_VALUE,
        LABEL_SPARK_CLUSTER_NAME, "cluster-name");
    assertEquals(expected, policy.getSpec().getPodSelector().getMatchLabels());
    assertTrue(policy.getSpec().getEgress().isEmpty());
    assertEquals(1, policy.getSpec().getIngress().size());
    var from = policy.getSpec().getIngress().get(0).getFrom();
    assertEquals(2, from.size());
    assertEquals(Map.of(LABEL_SPARK_CLUSTER_NAME, "cluster-name"),
        from.get(0).getPodSelector().getMatchLabels());
    assertEquals(Map.of(LABEL_SPARK_ROLE_NAME, LABEL_SPARK_ROLE_DRIVER_VALUE),
        from.get(1).getPodSelector().getMatchLabels());
  }

  @Test
  void testWorkerNetworkPolicyWithMetricsIngress() {
    var scraper = new NetworkPolicyPeerBuilder()
        .withNewNamespaceSelector()
        .addToMatchLabels("kubernetes.io/metadata.name", "monitoring")
        .endNamespaceSelector()
        .build();
    var networkPolicySpec = mock(WorkerNetworkPolicySpec.class);
    when(networkPolicySpec.getMetricsPort()).thenReturn(9404);
    when(networkPolicySpec.getMetricsIngress()).thenReturn(List.of(scraper));
    when(workerSpec.getNetworkPolicy()).thenReturn(networkPolicySpec);
    SparkClusterResourceSpec spec = new SparkClusterResourceSpec(cluster, new SparkConf());
    NetworkPolicy policy = spec.getWorkerNetworkPolicy();
    assertEquals(2, policy.getSpec().getIngress().size());

    var metricsIngress = policy.getSpec().getIngress().get(1);
    assertEquals(List.of(scraper), metricsIngress.getFrom());
    assertEquals(1, metricsIngress.getPorts().size());
    assertEquals(new IntOrString(9404), metricsIngress.getPorts().get(0).getPort());
    assertEquals("TCP", metricsIngress.getPorts().get(0).getProtocol());
  }

  @Test
  void testWorkerNetworkPolicyWithMetricsPortButNoIngress() {
    var networkPolicySpec = mock(WorkerNetworkPolicySpec.class);
    when(networkPolicySpec.getMetricsPort()).thenReturn(9404);
    when(networkPolicySpec.getMetricsIngress()).thenReturn(List.of());
    when(workerSpec.getNetworkPolicy()).thenReturn(networkPolicySpec);
    SparkClusterResourceSpec spec = new SparkClusterResourceSpec(cluster, new SparkConf());
    assertEquals(1, spec.getWorkerNetworkPolicy().getSpec().getIngress().size());
  }

  @Test
  void testWorkerNetworkPolicyWithMetricsIngressButNoPort() {
    var networkPolicySpec = mock(WorkerNetworkPolicySpec.class);
    // Mockito defaults Integer to 0 rather than null, so unset has to be stubbed explicitly.
    when(networkPolicySpec.getMetricsPort()).thenReturn(null);
    when(networkPolicySpec.getMetricsIngress())
        .thenReturn(List.of(new NetworkPolicyPeerBuilder().build()));
    when(workerSpec.getNetworkPolicy()).thenReturn(networkPolicySpec);
    SparkClusterResourceSpec spec = new SparkClusterResourceSpec(cluster, new SparkConf());
    assertEquals(1, spec.getWorkerNetworkPolicy().getSpec().getIngress().size());
  }

  @Test
  void testWorkerNetworkPolicyRejectsWebUiMetricsPort() {
    var networkPolicySpec = mock(WorkerNetworkPolicySpec.class);
    when(networkPolicySpec.getMetricsPort()).thenReturn(8081);
    when(networkPolicySpec.getMetricsIngress())
        .thenReturn(List.of(new NetworkPolicyPeerBuilder().build()));
    when(workerSpec.getNetworkPolicy()).thenReturn(networkPolicySpec);
    assertThrows(
        IllegalArgumentException.class,
        () -> new SparkClusterResourceSpec(cluster, new SparkConf()));
  }

  @Test
  void testEmptyHorizontalPodAutoscalerByDefault() {
    SparkClusterResourceSpec spec = new SparkClusterResourceSpec(cluster, new SparkConf());
    assertEquals(Optional.empty(), spec.getHorizontalPodAutoscaler());
  }

  @Test
  void testHorizontalPodAutoscaler() {
    var instanceConfig = new WorkerInstanceConfig();
    instanceConfig.setInitWorkers(1);
    instanceConfig.setMinWorkers(1);
    instanceConfig.setMaxWorkers(3);
    var clusterTolerations = new ClusterTolerations();
    clusterTolerations.setInstanceConfig(instanceConfig);
    when(clusterSpec.getClusterTolerations()).thenReturn(clusterTolerations);

    SparkClusterResourceSpec spec = new SparkClusterResourceSpec(cluster, new SparkConf());
    assertTrue(spec.getHorizontalPodAutoscaler().isPresent());
    var hpa = spec.getHorizontalPodAutoscaler().get();
    assertEquals("autoscaling/v2", hpa.getApiVersion());
    assertEquals("HorizontalPodAutoscaler", hpa.getKind());
    assertEquals("my-namespace", hpa.getMetadata().getNamespace());
    assertEquals("cluster-name-worker-hpa", hpa.getMetadata().getName());
    assertEquals(VERSION, hpa.getMetadata().getLabels().get(LABEL_SPARK_VERSION_NAME));
    assertEquals(1, hpa.getSpec().getMinReplicas());
    assertEquals(3, hpa.getSpec().getMaxReplicas());
    assertEquals(1, hpa.getSpec().getMetrics().size());
    assertEquals("worker", hpa.getSpec().getMetrics().get(0).getContainerResource().getContainer());
  }

  @Test
  void testPodDisruptionBudgetCreation() {
    var instanceConfig = new WorkerInstanceConfig();
    instanceConfig.setMinWorkers(1);
    var clusterTolerations = new ClusterTolerations();
    clusterTolerations.setInstanceConfig(instanceConfig);
    when(clusterSpec.getClusterTolerations()).thenReturn(clusterTolerations);

    SparkClusterResourceSpec spec = new SparkClusterResourceSpec(cluster, new SparkConf());
    assertTrue(spec.getPodDisruptionBudget().isPresent());
    var pdb = spec.getPodDisruptionBudget().get();
    assertEquals("policy/v1", pdb.getApiVersion());
    assertEquals("PodDisruptionBudget", pdb.getKind());
    assertEquals("my-namespace", pdb.getMetadata().getNamespace());
    assertEquals("cluster-name-worker-pdb", pdb.getMetadata().getName());
    assertEquals(VERSION, pdb.getMetadata().getLabels().get(LABEL_SPARK_VERSION_NAME));
    assertEquals(1, pdb.getSpec().getMinAvailable().getIntVal());
    assertEquals(
        Map.of(
            LABEL_SPARK_CLUSTER_NAME,
            "cluster-name",
            LABEL_SPARK_ROLE_NAME,
            LABEL_SPARK_ROLE_WORKER_VALUE),
        pdb.getSpec().getSelector().getMatchLabels());
  }

  @Test
  void testPodDisruptionBudgetAbsence() {
    var instanceConfig = new WorkerInstanceConfig();
    instanceConfig.setMinWorkers(0);
    var clusterTolerations = new ClusterTolerations();
    clusterTolerations.setInstanceConfig(instanceConfig);
    when(clusterSpec.getClusterTolerations()).thenReturn(clusterTolerations);

    SparkClusterResourceSpec spec = new SparkClusterResourceSpec(cluster, new SparkConf());
    assertTrue(spec.getPodDisruptionBudget().isEmpty());
  }
}
