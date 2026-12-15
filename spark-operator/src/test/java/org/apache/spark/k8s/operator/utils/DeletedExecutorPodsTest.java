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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import org.junit.jupiter.api.Test;

import org.apache.spark.k8s.operator.Constants;
import org.apache.spark.k8s.operator.SparkApplication;
import org.apache.spark.k8s.operator.status.ExecutorState;
import org.apache.spark.k8s.operator.utils.DeletedExecutorPods.DeletedExecutor;

class DeletedExecutorPodsTest {
  private static final ResourceID APP = new ResourceID("app", "ns");
  private static final Instant START = Instant.parse("2026-12-01T10:00:00Z");

  /** Every application exists, and none is being deleted. */
  private static final Function<ResourceID, Optional<SparkApplication>> LIVE =
      id -> Optional.of(application(id, null));

  private final TestClock clock = new TestClock();

  /** A clock which tests move forward. */
  private static final class TestClock extends Clock {
    private Instant now = START;

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }

    @Override
    public Instant instant() {
      return now;
    }

    void advance(Duration duration) {
      now = now.plus(duration);
    }
  }

  private static SparkApplication application(ResourceID id, String deletionTimestamp) {
    SparkApplication app = TestUtils.createMockApp(id.getNamespace().orElseThrow());
    app.getMetadata().setName(id.getName());
    app.getMetadata().setDeletionTimestamp(deletionTimestamp);
    return app;
  }

  private static Pod pod(String name, String role, String appName, String phase) {
    PodBuilder builder =
        new PodBuilder()
            .withNewMetadata()
            .withName(name)
            .withNamespace("ns")
            .withCreationTimestamp("2026-12-01T09:00:00Z")
            .addToLabels(Constants.LABEL_SPARK_APP_ID, "app-0")
            .addToOwnerReferences(new OwnerReferenceBuilder().withUid("driver-uid").build())
            .endMetadata()
            .withNewStatus()
            .withPhase(phase)
            .endStatus();
    if (role != null) {
      builder.editMetadata().addToLabels(Constants.LABEL_SPARK_ROLE_NAME, role).endMetadata();
    }
    if (appName != null) {
      builder
          .editMetadata()
          .addToLabels(Constants.LABEL_SPARK_APPLICATION_NAME, appName)
          .endMetadata();
    }
    return builder.build();
  }

  private static Pod executor(String name, String phase) {
    return pod(name, Constants.LABEL_SPARK_ROLE_EXECUTOR_VALUE, "app", phase);
  }

  private static Set<String> names(DeletedExecutorPods deleted, ResourceID application) {
    return deleted.get(application).stream()
        .map(DeletedExecutor::podName)
        .collect(Collectors.toSet());
  }

  @Test
  void recordsTheExecutorPodsWhichCompletedOrFailed() {
    DeletedExecutorPods deleted = new DeletedExecutorPods(clock);
    deleted.record(executor("app-exec-1", "Succeeded"), LIVE);
    deleted.record(executor("app-exec-2", "Failed"), LIVE);
    List<DeletedExecutor> recorded = List.copyOf(deleted.get(APP));
    assertEquals(Set.of("app-exec-1", "app-exec-2"), names(deleted, APP));
    DeletedExecutor first =
        recorded.stream().filter(e -> "app-exec-1".equals(e.podName())).findFirst().orElseThrow();
    assertEquals("app-0", first.sparkAppId());
    assertEquals(ExecutorState.COMPLETED, first.state());
    assertEquals("driver-uid", first.ownerReferences().get(0).getUid());
    assertEquals(Instant.parse("2026-12-01T09:00:00Z"), first.created());
    assertEquals(START, first.recorded());
  }

  @Test
  void ignoresOtherPods() {
    DeletedExecutorPods deleted = new DeletedExecutorPods(clock);
    deleted.record(executor("app-exec-1", "Running"), LIVE);
    deleted.record(executor("app-exec-2", "Pending"), LIVE);
    deleted.record(
        pod("app-driver", Constants.LABEL_SPARK_ROLE_DRIVER_VALUE, "app", "Succeeded"), LIVE);
    deleted.record(pod("app-exec-3", null, "app", "Succeeded"), LIVE);
    deleted.record(
        pod("app-exec-4", Constants.LABEL_SPARK_ROLE_EXECUTOR_VALUE, null, "Failed"), LIVE);
    deleted.record(new PodBuilder().withNewMetadata().withName("bare").endMetadata().build(), LIVE);
    assertTrue(deleted.get(APP).isEmpty());
  }

  @Test
  void ignoresTheExecutorPodsOfAnApplicationWhichIsGoneOrBeingDeleted() {
    // e.g. the executor pods which terminate after the clean up of a deleted application
    DeletedExecutorPods deleted = new DeletedExecutorPods(clock);
    deleted.record(executor("app-exec-1", "Succeeded"), id -> Optional.empty());
    deleted.record(
        executor("app-exec-2", "Succeeded"),
        id -> Optional.of(application(id, "2026-12-01T10:00:00Z")));
    assertTrue(deleted.get(APP).isEmpty());
  }

  @Test
  void forgetsTheExecutorsWhichNoReconciliationRecorded() {
    // e.g. on a standby replica, which watches the pods but does not reconcile
    DeletedExecutorPods deleted = new DeletedExecutorPods(clock);
    deleted.record(executor("app-exec-1", "Succeeded"), LIVE);
    clock.advance(DeletedExecutorPods.RETENTION.minusSeconds(1));
    deleted.record(
        pod("other-exec-1", Constants.LABEL_SPARK_ROLE_EXECUTOR_VALUE, "other", "Succeeded"),
        LIVE);
    assertEquals(Set.of("app-exec-1"), names(deleted, APP));
    clock.advance(Duration.ofSeconds(2));
    assertTrue(deleted.get(APP).isEmpty());
    // A later recording sweeps the expired executors of every application
    clock.advance(DeletedExecutorPods.RETENTION);
    deleted.record(executor("app-exec-2", "Succeeded"), LIVE);
    assertEquals(Set.of("app-exec-2"), names(deleted, APP));
    assertTrue(deleted.get(new ResourceID("other", "ns")).isEmpty());
  }

  @Test
  void keepsAtMostTheNewestExecutorsOfAnApplication() {
    DeletedExecutorPods deleted = new DeletedExecutorPods(clock);
    for (int i = 0; i <= DeletedExecutorPods.MAX_PER_APPLICATION; i++) {
      deleted.record(executor("app-exec-" + i, "Succeeded"), LIVE);
      clock.advance(Duration.ofMillis(1));
    }
    Set<String> names = names(deleted, APP);
    assertEquals(DeletedExecutorPods.MAX_PER_APPLICATION, names.size());
    assertTrue(!names.contains("app-exec-0") && names.contains("app-exec-1"));
  }

  @Test
  void removeForgetsOnlyTheGivenExecutors() {
    DeletedExecutorPods deleted = new DeletedExecutorPods(clock);
    deleted.record(executor("app-exec-1", "Succeeded"), LIVE);
    List<DeletedExecutor> recorded = List.copyOf(deleted.get(APP));
    deleted.record(executor("app-exec-2", "Failed"), LIVE);
    deleted.remove(APP, recorded);
    assertEquals(Set.of("app-exec-2"), names(deleted, APP));
    deleted.remove(APP, deleted.get(APP));
    assertTrue(deleted.get(APP).isEmpty());
    deleted.remove(APP, List.of());
    assertTrue(deleted.get(APP).isEmpty());
  }

  @Test
  void removeKeepsAnExecutorWhichWasRecordedAgainMeanwhile() {
    DeletedExecutorPods deleted = new DeletedExecutorPods(clock);
    deleted.record(executor("app-exec-1", "Succeeded"), LIVE);
    List<DeletedExecutor> recorded = List.copyOf(deleted.get(APP));
    // A pod of the same name, e.g. of another attempt with a configured spark.app.id, which failed
    deleted.record(executor("app-exec-1", "Failed"), LIVE);
    deleted.remove(APP, recorded);
    assertEquals(
        List.of(ExecutorState.FAILED),
        deleted.get(APP).stream().map(DeletedExecutor::state).toList());
  }

  @Test
  void clearForgetsTheExecutorsOfOneApplication() {
    DeletedExecutorPods deleted = new DeletedExecutorPods(clock);
    deleted.record(executor("app-exec-1", "Succeeded"), LIVE);
    deleted.record(
        pod("other-exec-1", Constants.LABEL_SPARK_ROLE_EXECUTOR_VALUE, "other", "Succeeded"),
        LIVE);
    deleted.clear(APP);
    assertTrue(deleted.get(APP).isEmpty());
    assertEquals(1, deleted.get(new ResourceID("other", "ns")).size());
  }
}
