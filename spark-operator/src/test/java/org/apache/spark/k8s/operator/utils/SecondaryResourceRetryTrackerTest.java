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

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import org.junit.jupiter.api.Test;

import org.apache.spark.k8s.operator.SparkApplication;
import org.apache.spark.k8s.operator.status.ApplicationAttemptInfo;
import org.apache.spark.k8s.operator.status.ApplicationAttemptSummary;
import org.apache.spark.k8s.operator.status.ApplicationState;
import org.apache.spark.k8s.operator.status.ApplicationStateSummary;
import org.apache.spark.k8s.operator.status.ApplicationStatus;

class SecondaryResourceRetryTrackerTest {

  private final AtomicLong nanoTime = new AtomicLong(1_000_000L);
  private final SecondaryResourceRetryTracker tracker =
      new SecondaryResourceRetryTracker(nanoTime::get);

  @Test
  void enforcesDueTimeAndRemovesEntryWhenDue() {
    SparkApplication app = buildApp("uid-1", 0L);
    Pod pod = buildPod("driver-pod");
    SecondaryResourceRetryTracker.ResourceKey key =
        SecondaryResourceRetryTracker.keyOf(pod, app);

    tracker.record(key, 2L, 3L, 5000L, 429);

    nanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(1500L));
    SecondaryResourceRetryTracker.TakeResult early = tracker.takeIfDue(key);
    assertFalse(early.isDue());
    assertEquals(Duration.ofMillis(3500L), early.remaining());
    assertEquals(2L, early.attemptCount());
    assertEquals(3L, early.maxAttempts());
    assertEquals(429, early.responseCode());
    assertEquals(1, tracker.trackedCount());

    // Advance past due time -> entry is returned and removed atomically.
    nanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(3500L));
    SecondaryResourceRetryTracker.TakeResult due = tracker.takeIfDue(key);
    assertTrue(due.isDue());
    assertEquals(2L, due.attemptCount());
    assertEquals(0, tracker.trackedCount());

    // Subsequent lookup starts fresh at attempt 1.
    SecondaryResourceRetryTracker.TakeResult next = tracker.takeIfDue(key);
    assertTrue(next.isDue());
    assertEquals(1L, next.attemptCount());
  }

  @Test
  void isolatesEntriesByOwnerUidAndAttemptId() {
    Pod pod = buildPod("same-driver-pod");
    SparkApplication app1 = buildApp("uid-1", 0L);
    SparkApplication app2 = buildApp("uid-2", 0L);
    SparkApplication app1Attempt2 = buildApp("uid-1", 1L);

    tracker.record(SecondaryResourceRetryTracker.keyOf(pod, app1), 3L, 3L, 5000L, 429);

    // A recreated app with a new UID starts fresh at attempt 1.
    SecondaryResourceRetryTracker.TakeResult recreated =
        tracker.takeIfDue(SecondaryResourceRetryTracker.keyOf(pod, app2));
    assertTrue(recreated.isDue());
    assertEquals(1L, recreated.attemptCount());
    assertTrue(tracker.remainingBackoff(app2).isEmpty());

    // A restart attempt of the same app starts fresh at attempt 1.
    SecondaryResourceRetryTracker.TakeResult nextAttempt =
        tracker.takeIfDue(SecondaryResourceRetryTracker.keyOf(pod, app1Attempt2));
    assertTrue(nextAttempt.isDue());
    assertEquals(1L, nextAttempt.attemptCount());
    assertTrue(tracker.remainingBackoff(app1Attempt2).isEmpty());

    // Original owner/attempt still has its pending backoff.
    assertTrue(tracker.remainingBackoff(app1).isPresent());
  }

  @Test
  void fallsBackToControllerOwnerReferenceUidWhenOwnerIsNull() {
    Pod podOwnedByA =
        new PodBuilder()
            .withNewMetadata()
            .withName("shared-name")
            .withNamespace("default")
            .withOwnerReferences(
                new OwnerReferenceBuilder().withUid("owner-a").withController(true).build())
            .endMetadata()
            .build();
    Pod podOwnedByB =
        new PodBuilder()
            .withNewMetadata()
            .withName("shared-name")
            .withNamespace("default")
            .withOwnerReferences(
                new OwnerReferenceBuilder().withUid("owner-b").withController(true).build())
            .endMetadata()
            .build();

    tracker.record(SecondaryResourceRetryTracker.keyOf(podOwnedByA, null), 3L, 3L, 5000L, 429);

    SecondaryResourceRetryTracker.TakeResult otherOwner =
        tracker.takeIfDue(SecondaryResourceRetryTracker.keyOf(podOwnedByB, null));
    assertTrue(otherOwner.isDue());
    assertEquals(1L, otherOwner.attemptCount());
  }

  @Test
  void remainingBackoffReturnsDelayUntilDueWithoutConsumingEntry() {
    SparkApplication app = buildApp("uid-remaining", 0L);
    Pod pod = buildPod("driver-pod");
    SecondaryResourceRetryTracker.ResourceKey key =
        SecondaryResourceRetryTracker.keyOf(pod, app);

    tracker.record(key, 2L, 3L, 5000L, 429);

    nanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(2000L));
    assertEquals(Optional.of(Duration.ofMillis(3000L)), tracker.remainingBackoff(app));
    assertEquals(1, tracker.trackedCount());

    // Once due, remainingBackoff is empty, but the entry remains for takeIfDue to consume.
    nanoTime.addAndGet(TimeUnit.MILLISECONDS.toNanos(3000L));
    assertEquals(Optional.empty(), tracker.remainingBackoff(app));
    assertEquals(1, tracker.trackedCount());

    SecondaryResourceRetryTracker.TakeResult due = tracker.takeIfDue(key);
    assertTrue(due.isDue());
    assertEquals(2L, due.attemptCount());
    assertEquals(0, tracker.trackedCount());
  }

  @Test
  void clearOwnerDropsOnlyThatOwnersEntries() {
    SparkApplication app1 = buildApp("uid-clear-1", 0L);
    SparkApplication app2 = buildApp("uid-clear-2", 0L);
    tracker.record(SecondaryResourceRetryTracker.keyOf(buildPod("p1"), app1), 2L, 3L, 5000L, 429);
    tracker.record(SecondaryResourceRetryTracker.keyOf(buildPod("p2"), app2), 2L, 3L, 5000L, 429);

    tracker.clearOwner(app1);

    assertEquals(1, tracker.trackedCount());
    assertTrue(tracker.remainingBackoff(app1).isEmpty());
    assertTrue(tracker.remainingBackoff(app2).isPresent());
  }

  @Test
  void sweepsAbandonedStaleEntriesThatAreNeverLookedUpAgain() {
    SparkApplication abandoned = buildApp("uid-abandoned", 0L);
    SparkApplication active = buildApp("uid-active", 0L);
    tracker.record(
        SecondaryResourceRetryTracker.keyOf(buildPod("abandoned-pod"), abandoned),
        2L,
        3L,
        5000L,
        429);
    assertEquals(1, tracker.trackedCount());

    // Advance past STALE_AFTER_NANOS; a lookup for an unrelated key sweeps the abandoned entry.
    nanoTime.addAndGet(SecondaryResourceRetryTracker.STALE_AFTER_NANOS + 1L);
    tracker.takeIfDue(SecondaryResourceRetryTracker.keyOf(buildPod("other-pod"), active));

    assertEquals(0, tracker.trackedCount());
  }

  private static SparkApplication buildApp(String uid, long attemptId) {
    SparkApplication app = new SparkApplication();
    app.setMetadata(
        new ObjectMetaBuilder()
            .withName("app")
            .withNamespace("default")
            .withUid(uid)
            .build());
    ApplicationAttemptSummary attemptSummary =
        new ApplicationAttemptSummary(new ApplicationAttemptInfo(attemptId, 0L, 0L, 0L));
    app.setStatus(
        new ApplicationStatus(
            new ApplicationState(ApplicationStateSummary.Submitted, ""),
            null,
            null,
            attemptSummary));
    return app;
  }

  private static Pod buildPod(String name) {
    return new PodBuilder()
        .withNewMetadata()
        .withName(name)
        .withNamespace("default")
        .endMetadata()
        .build();
  }
}
