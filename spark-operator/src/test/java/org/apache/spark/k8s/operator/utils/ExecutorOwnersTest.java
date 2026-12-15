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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import io.fabric8.kubernetes.api.model.apps.ReplicaSetBuilder;
import io.fabric8.kubernetes.api.model.apps.StatefulSetBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import org.junit.jupiter.api.Test;

@EnableKubernetesMockClient(crud = true)
class ExecutorOwnersTest {
  private static final String NS = "default";

  private KubernetesClient client;

  private static OwnerReference reference(String kind, String name, String uid) {
    return new OwnerReferenceBuilder()
        .withApiVersion("Pod".equals(kind) ? "v1" : "apps/v1")
        .withKind(kind)
        .withName(name)
        .withUid(uid)
        .build();
  }

  @Test
  void readsTheOwnersOfAStatefulSetOnceAndRemembersThem() {
    OwnerReference driver = reference("Pod", "pi-driver", "driver-uid");
    String uid =
        client
            .apps()
            .statefulSets()
            .inNamespace(NS)
            .resource(
                new StatefulSetBuilder()
                    .withNewMetadata()
                    .withName("pi-exec")
                    .withNamespace(NS)
                    .withOwnerReferences(driver)
                    .endMetadata()
                    .build())
            .create()
            .getMetadata()
            .getUid();
    ExecutorOwners owners = new ExecutorOwners();
    OwnerReference statefulSet = reference("StatefulSet", "pi-exec", uid);
    assertEquals(List.of(driver), owners.ownersOf(client, NS, statefulSet));
    // The ownership of an object never changes, so it is not read again
    client.apps().statefulSets().inNamespace(NS).withName("pi-exec").delete();
    assertEquals(List.of(driver), owners.ownersOf(client, NS, statefulSet));
    assertEquals(1, owners.rememberedCount());
  }

  @Test
  void anObjectWhichIsGoneOrAnotherOneWithTheSameNameHasNoOwners() {
    ExecutorOwners owners = new ExecutorOwners();
    assertTrue(
        owners.ownersOf(client, NS, reference("ReplicaSet", "pi-exec-abc", "gone-uid")).isEmpty());
    client
        .apps()
        .replicaSets()
        .inNamespace(NS)
        .resource(
            new ReplicaSetBuilder()
                .withNewMetadata()
                .withName("pi-exec-abc")
                .withNamespace(NS)
                .withOwnerReferences(reference("Deployment", "pi-exec", "deploy-uid"))
                .endMetadata()
                .build())
        .create();
    // The ReplicaSet named by the reference was deleted and created again with another UID
    assertTrue(
        owners.ownersOf(client, NS, reference("ReplicaSet", "pi-exec-abc", "gone-uid")).isEmpty());
    assertEquals(0, owners.rememberedCount());
  }

  @Test
  void onlyStatefulSetsReplicaSetsAndDeploymentsAreLookedUp() {
    assertTrue(ExecutorOwners.isIntermediate(reference("StatefulSet", "s", "u")));
    assertTrue(ExecutorOwners.isIntermediate(reference("ReplicaSet", "r", "u")));
    assertTrue(ExecutorOwners.isIntermediate(reference("Deployment", "d", "u")));
    assertFalse(ExecutorOwners.isIntermediate(reference("Pod", "p", "u")));
    assertTrue(new ExecutorOwners().ownersOf(client, NS, reference("Pod", "p", "u")).isEmpty());
  }
}
