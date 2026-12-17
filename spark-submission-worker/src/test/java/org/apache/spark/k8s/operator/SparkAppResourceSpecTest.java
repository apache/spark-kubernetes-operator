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

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;

import io.fabric8.kubernetes.api.model.ConfigMap;
import io.fabric8.kubernetes.api.model.ConfigMapBuilder;
import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.ContainerBuilder;
import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.ServiceSpec;
import io.fabric8.kubernetes.api.model.ServiceSpecBuilder;
import io.fabric8.kubernetes.api.model.Volume;
import io.fabric8.kubernetes.api.model.VolumeMount;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import org.apache.spark.SparkConf;
import org.apache.spark.deploy.k8s.KubernetesDriverSpec;
import org.apache.spark.deploy.k8s.SparkPod;
import org.apache.spark.k8s.operator.spec.DriverGrpcRouteSpec;
import org.apache.spark.k8s.operator.spec.DriverHttpRouteSpec;
import org.apache.spark.k8s.operator.spec.DriverServiceIngressSpec;

class SparkAppResourceSpecTest {

  @Test
  void testDriverResourceIncludesConfigMap() {
    SparkAppDriverConf mockConf = mock(SparkAppDriverConf.class);
    when(mockConf.configMapNameDriver()).thenReturn("foo-configmap");
    when(mockConf.sparkConf())
        .thenReturn(new SparkConf().set("spark.kubernetes.namespace", "foo-namespace"));

    Pod driver = buildBasicPod("driver");
    SparkPod sparkPod = new SparkPod(driver, buildBasicContainer());

    // Add some mock resources and pre-resources
    Pod pod1 = buildBasicPod("pod-1");
    Pod pod2 = buildBasicPod("pod-2");
    List<HasMetadata> preResourceList = List.of(pod1);
    List<HasMetadata> resourceList = List.of(pod2);
    KubernetesDriverSpec spec =
        KubernetesDriverSpec.create(sparkPod, preResourceList, resourceList, Map.of());

    SparkAppResourceSpec appResourceSpec =
        new SparkAppResourceSpec(mockConf, spec, List.of(), List.of(), List.of(), List.of());

    Assertions.assertEquals(2, appResourceSpec.getDriverResources().size());
    Assertions.assertEquals(1, appResourceSpec.getDriverPreResources().size());
    Assertions.assertEquals(Pod.class, appResourceSpec.getDriverResources().get(0).getClass());
    Assertions.assertEquals(
        ConfigMap.class, appResourceSpec.getDriverResources().get(1).getClass());
    Assertions.assertEquals(pod1, appResourceSpec.getDriverPreResources().get(0));
    Assertions.assertEquals(pod2, appResourceSpec.getDriverResources().get(0));

    ConfigMap proposedConfigMap = (ConfigMap) appResourceSpec.getDriverResources().get(1);
    Assertions.assertEquals("foo-configmap", proposedConfigMap.getMetadata().getName());
    Assertions.assertEquals(
        "foo-namespace", proposedConfigMap.getData().get("spark.kubernetes.namespace"));
    Assertions.assertEquals("foo-namespace", proposedConfigMap.getMetadata().getNamespace());

    Assertions.assertEquals(2, appResourceSpec.getConfiguredPod().getSpec().getVolumes().size());
    Volume proposedConfigVolume = appResourceSpec.getConfiguredPod().getSpec().getVolumes().get(1);
    Assertions.assertEquals("foo-configmap", proposedConfigVolume.getConfigMap().getName());

    Assertions.assertEquals(2, appResourceSpec.getConfiguredPod().getSpec().getContainers().size());
    Assertions.assertEquals(
        2,
        appResourceSpec
            .getConfiguredPod()
            .getSpec()
            .getContainers()
            .get(1)
            .getVolumeMounts()
            .size());
    VolumeMount proposedConfigVolumeMount =
        appResourceSpec
            .getConfiguredPod()
            .getSpec()
            .getContainers()
            .get(1)
            .getVolumeMounts()
            .get(1);
    Assertions.assertEquals(proposedConfigVolume.getName(), proposedConfigVolumeMount.getName());
  }

  @Test
  void testDriverResourceOverridesNamespace() {
    SparkAppDriverConf mockConf = mock(SparkAppDriverConf.class);
    when(mockConf.configMapNameDriver()).thenReturn("foo-configmap");
    when(mockConf.sparkConf())
        .thenReturn(new SparkConf().set("spark.kubernetes.namespace", "foo-namespace"));

    // Spark keeps the namespace of the driver pod template and of the resources which the driver
    // feature steps return
    Pod driver = buildBasicPod("driver");
    driver.getMetadata().setNamespace("bar-namespace");
    SparkPod sparkPod = new SparkPod(driver, buildBasicContainer());
    ConfigMap preResource =
        new ConfigMapBuilder()
            .withNewMetadata()
            .withName("foo-pre-resource")
            .withNamespace("bar-namespace")
            .endMetadata()
            .build();
    ConfigMap resource =
        new ConfigMapBuilder()
            .withNewMetadata()
            .withName("foo-resource")
            .withNamespace("bar-namespace")
            .endMetadata()
            .build();
    KubernetesDriverSpec spec =
        KubernetesDriverSpec.create(sparkPod, List.of(preResource), List.of(resource), Map.of());

    ObjectMeta serviceMeta = new ObjectMetaBuilder().withName("foo-service").build();
    ServiceSpec serviceSpec = new ServiceSpecBuilder().addNewPort().withPort(80).endPort().build();
    ObjectMeta meta =
        new ObjectMetaBuilder().withName("foo").withNamespace("bar-namespace").build();
    DriverServiceIngressSpec ingress =
        DriverServiceIngressSpec.builder()
            .serviceMetadata(serviceMeta)
            .serviceSpec(serviceSpec)
            .ingressMetadata(meta)
            .build();
    DriverHttpRouteSpec httpRoute =
        DriverHttpRouteSpec.builder()
            .serviceMetadata(serviceMeta)
            .serviceSpec(serviceSpec)
            .httpRouteMetadata(meta)
            .build();
    DriverGrpcRouteSpec grpcRoute =
        DriverGrpcRouteSpec.builder()
            .serviceMetadata(serviceMeta)
            .serviceSpec(serviceSpec)
            .grpcRouteMetadata(meta)
            .build();

    SparkAppResourceSpec appResourceSpec =
        new SparkAppResourceSpec(
            mockConf, spec, List.of(ingress), List.of(httpRoute), List.of(grpcRoute), List.of());

    Assertions.assertEquals(1, appResourceSpec.getDriverPreResources().size());
    Assertions.assertEquals(
        "foo-namespace",
        appResourceSpec.getDriverPreResources().get(0).getMetadata().getNamespace());
    List<HasMetadata> resources = appResourceSpec.getDriverResources();
    Assertions.assertEquals(
        List.of(
            "ConfigMap",
            "ConfigMap",
            "Service",
            "Ingress",
            "Service",
            "HTTPRoute",
            "Service",
            "GRPCRoute"),
        resources.stream().map(HasMetadata::getKind).toList());
    for (HasMetadata r : resources) {
      Assertions.assertEquals("foo-namespace", r.getMetadata().getNamespace());
    }
  }

  protected Container buildBasicContainer() {
    return new ContainerBuilder()
        .withName("foo-container")
        .addNewVolumeMount()
        .withName("placeholder")
        .endVolumeMount()
        .build();
  }

  protected Pod buildBasicPod(String name) {
    return new PodBuilder()
        .withNewMetadata()
        .withName(name)
        .endMetadata()
        .withNewSpec()
        .addNewContainer()
        .withName("placeholder")
        .endContainer()
        .addNewVolume()
        .withName("placeholder")
        .endVolume()
        .endSpec()
        .build();
  }
}
