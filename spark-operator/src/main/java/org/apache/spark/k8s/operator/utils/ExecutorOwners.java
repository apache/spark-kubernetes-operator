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

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import lombok.extern.slf4j.Slf4j;

/**
 * Finds the owners of the objects between an executor pod and its driver pod, for {@link
 * ExecutorStateUtils.CurrentAttempt}. With the default allocator, the driver pod owns its executor
 * pods. With the StatefulSet allocator, it owns a StatefulSet which owns them, and with the
 * Deployment allocator, it owns a Deployment which owns them through a ReplicaSet, see {@code
 * spark.kubernetes.allocation.pods.allocator}.
 *
 * <p>The ownership of an object never changes, so each StatefulSet, ReplicaSet or Deployment is
 * read once, from the API server, and its owners are remembered by its UID, for at most {@link
 * #MAX_ENTRIES} objects, the least recently used being forgotten first. An object which cannot be
 * read, e.g. one which is gone or which the operator may not read, has no owners, and is read again
 * the next time.
 */
@Slf4j
public final class ExecutorOwners {
  /** The number of objects whose owners are remembered at most. */
  static final int MAX_ENTRIES = 10_000;

  private static final String APPS_V1 = "apps/v1";

  private final Map<String, List<OwnerReference>> ownersByUid =
      Collections.synchronizedMap(
          new LinkedHashMap<>(16, 0.75f, true) {
            private static final long serialVersionUID = 1L;

            @Override
            protected boolean removeEldestEntry(final Map.Entry<String, List<OwnerReference>> e) {
              return size() > MAX_ENTRIES;
            }
          });
  private final AtomicBoolean forbiddenLogged = new AtomicBoolean();

  /**
   * Checks whether an owner reference names an object between executor pods and their driver pod:
   * a StatefulSet, a ReplicaSet or a Deployment.
   *
   * @param reference The owner reference.
   * @return True if the owners of the object it names are looked up.
   */
  public static boolean isIntermediate(final OwnerReference reference) {
    return APPS_V1.equals(reference.getApiVersion())
        && ("StatefulSet".equals(reference.getKind())
            || "ReplicaSet".equals(reference.getKind())
            || "Deployment".equals(reference.getKind()));
  }

  /**
   * Returns the owner references of the object which an owner reference names.
   *
   * @param client The Kubernetes client.
   * @param namespace The namespace of the object, the one of the executor pod.
   * @param reference The owner reference, of a StatefulSet, a ReplicaSet or a Deployment.
   * @return The owner references of the object, or none if it cannot be read, is another object
   *     with the same name, or is of another kind.
   */
  public List<OwnerReference> ownersOf(
      final KubernetesClient client, final String namespace, final OwnerReference reference) {
    if (!isIntermediate(reference) || reference.getUid() == null) {
      return List.of();
    }
    List<OwnerReference> remembered = ownersByUid.get(reference.getUid());
    if (remembered != null) {
      return remembered;
    }
    HasMetadata object;
    try {
      object =
          switch (reference.getKind()) {
            case "StatefulSet" ->
                client.apps().statefulSets().inNamespace(namespace)
                    .withName(reference.getName()).get();
            case "ReplicaSet" ->
                client.apps().replicaSets().inNamespace(namespace)
                    .withName(reference.getName()).get();
            default ->
                client.apps().deployments().inNamespace(namespace)
                    .withName(reference.getName()).get();
          };
    } catch (KubernetesClientException e) {
      if (e.getCode() == 403 && forbiddenLogged.compareAndSet(false, true)) {
        log.warn(
            "Cannot read the {} {}/{} which owns executor pods, so its executors are not counted; "
                + "the operator needs get on statefulsets, replicasets and deployments in the "
                + "apps API group",
            reference.getKind(),
            namespace,
            reference.getName(),
            e);
      } else {
        log.debug("Cannot read the owners of {} {}/{}", reference.getKind(), namespace,
            reference.getName(), e);
      }
      return List.of();
    }
    // A missing object, or another one with the same name, does not own the executor pods
    if (object == null || !reference.getUid().equals(object.getMetadata().getUid())) {
      return List.of();
    }
    List<OwnerReference> owners =
        object.getMetadata().getOwnerReferences() == null
            ? List.of()
            : List.copyOf(object.getMetadata().getOwnerReferences());
    ownersByUid.put(reference.getUid(), owners);
    return owners;
  }

  /**
   * Returns the number of objects whose owners are remembered.
   *
   * @return The number of remembered objects.
   */
  int rememberedCount() {
    return ownersByUid.size();
  }
}
