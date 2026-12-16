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

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.OwnerReference;

import org.apache.spark.k8s.operator.BaseResource;
import org.apache.spark.k8s.operator.status.BaseAttemptSummary;
import org.apache.spark.k8s.operator.status.BaseStatus;

/**
 * Tracks parked secondary-resource creation retries across reconciles so that a backoff delay
 * exceeding {@code spark.kubernetes.operator.api.secondaryResourceCreateMaxBlockingDelayMillis} can
 * requeue instead of blocking the reconciler thread without resetting the attempt counter or losing
 * the due time.
 *
 * <p>Entries are keyed by owner UID, attempt ID, resource class, namespace and name so that a
 * deleted-and-recreated resource or a new restart attempt never inherits a previous owner's count.
 * Reading a due entry removes it immediately, and only a parked retry writes one back, so every
 * non-park exit drops the entry by construction. Abandoned entries whose keys are never looked up
 * again are swept inline once per {@link #STALE_AFTER_NANOS} interval.
 */
public final class SecondaryResourceRetryTracker {

  /**
   * Safety net after which an abandoned entry (e.g. a deleted application whose cleanup was
   * skipped or a reconcile that failed before reaching the parked resource) is treated as stale
   * and swept.
   */
  static final long STALE_AFTER_NANOS = TimeUnit.MINUTES.toNanos(30);

  /** Shared tracker used by {@link ReconcilerUtils}. */
  static final SecondaryResourceRetryTracker DEFAULT =
      new SecondaryResourceRetryTracker(System::nanoTime);

  private final LongSupplier nanoTime;
  private final ConcurrentHashMap<ResourceKey, Entry> entries = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<OwnerKey, ResourceKey> parkedByOwner = new ConcurrentHashMap<>();
  private final AtomicLong lastSweep;

  SecondaryResourceRetryTracker(LongSupplier nanoTime) {
    this.nanoTime = nanoTime;
    this.lastSweep = new AtomicLong(nanoTime.getAsLong());
  }

  /**
   * Returns the remaining backoff delay if the given primary resource currently has a parked
   * secondary-resource creation retry whose due time has not elapsed yet.
   *
   * @param owner The primary resource being reconciled.
   * @return The remaining delay, or empty if no parked retry is pending or it is due now.
   */
  public static Optional<Duration> remainingBackoffFor(final BaseResource<?, ?, ?, ?, ?> owner) {
    return DEFAULT.remainingBackoff(owner);
  }

  /**
   * Drops any parked secondary-resource creation retry entries belonging to the given primary
   * resource.
   *
   * @param owner The primary resource being cleaned up or terminated.
   */
  public static void clearFor(final BaseResource<?, ?, ?, ?, ?> owner) {
    DEFAULT.clearOwner(owner);
  }

  /**
   * Atomically inspects the parked retry for {@code key}. If a non-stale retry is still waiting
   * for its due time, the entry is kept and a not-due result with the remaining delay is returned.
   * Otherwise any existing entry is removed and a due result carrying the next attempt count (or
   * {@code 1} when absent/stale) is returned.
   */
  TakeResult takeIfDue(ResourceKey key) {
    long now = nanoTime.getAsLong();
    sweep(now);
    AtomicReference<TakeResult> result = new AtomicReference<>(TakeResult.due(1L));
    entries.compute(
        key,
        (k, entry) -> {
          if (entry == null) {
            result.set(TakeResult.due(1L));
            return null;
          }
          if (entry.isStale(now)) {
            removeOwnerPointer(k);
            result.set(TakeResult.due(1L));
            return null;
          }
          long remainingNanos = entry.remainingNanos(now);
          if (remainingNanos > 0L) {
            result.set(
                TakeResult.notDue(
                    ceilMillis(remainingNanos),
                    entry.attemptCount(),
                    entry.maxAttempts(),
                    entry.responseCode()));
            return entry;
          }
          removeOwnerPointer(k);
          result.set(TakeResult.due(entry.attemptCount()));
          return null;
        });
    return result.get();
  }

  /**
   * Records a parked retry with its attempt count and due time.
   */
  void record(
      ResourceKey key, long attemptCount, long maxAttempts, long delayMillis, int responseCode) {
    long now = nanoTime.getAsLong();
    sweep(now);
    long dueAtNanos = now + TimeUnit.MILLISECONDS.toNanos(Math.max(0L, delayMillis));
    entries.put(key, new Entry(attemptCount, maxAttempts, dueAtNanos, now, responseCode));
    if (key.ownerUid() != null) {
      parkedByOwner.put(key.ownerKey(), key);
    }
  }

  /**
   * Returns the remaining backoff duration if {@code owner} currently has a parked retry whose
   * due time has not elapsed yet, without consuming the entry. Callers can use this at the start
   * of an init step to skip redundant API requests (GETs and server-side apply) on early
   * reconciles while the API server is throttling.
   */
  Optional<Duration> remainingBackoff(BaseResource<?, ?, ?, ?, ?> owner) {
    if (parkedByOwner.isEmpty() || owner == null || owner.getMetadata() == null) {
      return Optional.empty();
    }
    String ownerUid = owner.getMetadata().getUid();
    if (ownerUid == null) {
      return Optional.empty();
    }
    OwnerKey ownerKey = new OwnerKey(ownerUid, attemptIdOf(owner));
    ResourceKey resourceKey = parkedByOwner.get(ownerKey);
    if (resourceKey == null) {
      return Optional.empty();
    }
    Entry entry = entries.get(resourceKey);
    if (entry == null) {
      parkedByOwner.remove(ownerKey, resourceKey);
      return Optional.empty();
    }
    long now = nanoTime.getAsLong();
    if (entry.isStale(now)) {
      if (entries.remove(resourceKey, entry)) {
        parkedByOwner.remove(ownerKey, resourceKey);
      }
      return Optional.empty();
    }
    long remainingNanos = entry.remainingNanos(now);
    if (remainingNanos > 0L) {
      return Optional.of(ceilMillis(remainingNanos));
    }
    return Optional.empty();
  }

  /**
   * Drops all parked retry entries belonging to {@code owner}.
   */
  void clearOwner(BaseResource<?, ?, ?, ?, ?> owner) {
    if (parkedByOwner.isEmpty() || owner == null || owner.getMetadata() == null) {
      return;
    }
    String ownerUid = owner.getMetadata().getUid();
    if (ownerUid == null) {
      return;
    }
    entries.keySet().removeIf(k -> ownerUid.equals(k.ownerUid()));
    parkedByOwner.keySet().removeIf(k -> ownerUid.equals(k.ownerUid()));
  }

  /** Returns the number of tracked resource entries, for tests verifying sweep/cleanup. */
  int trackedCount() {
    return entries.size();
  }

  static ResourceKey keyOf(HasMetadata resource, BaseResource<?, ?, ?, ?, ?> owner) {
    String ownerUid = ownerUidOf(owner, resource);
    long attemptId = attemptIdOf(owner);
    ObjectMeta metadata = resource.getMetadata();
    String namespace =
        metadata != null && metadata.getNamespace() != null ? metadata.getNamespace() : "";
    String name = metadata != null && metadata.getName() != null ? metadata.getName() : "";
    return new ResourceKey(ownerUid, attemptId, resource.getClass().getName(), namespace, name);
  }

  private void sweep(long now) {
    if (entries.isEmpty()) {
      return;
    }
    long previous = lastSweep.get();
    if (now - previous >= STALE_AFTER_NANOS && lastSweep.compareAndSet(previous, now)) {
      entries
          .entrySet()
          .removeIf(
              e -> {
                if (e.getValue().isStale(now)) {
                  removeOwnerPointer(e.getKey());
                  return true;
                }
                return false;
              });
    }
  }

  private void removeOwnerPointer(ResourceKey key) {
    if (key.ownerUid() != null) {
      parkedByOwner.remove(key.ownerKey(), key);
    }
  }

  private static String ownerUidOf(BaseResource<?, ?, ?, ?, ?> owner, HasMetadata resource) {
    if (owner != null) {
      return owner.getMetadata() != null ? owner.getMetadata().getUid() : null;
    }
    ObjectMeta metadata = resource.getMetadata();
    if (metadata == null) {
      return null;
    }
    List<OwnerReference> ownerReferences = metadata.getOwnerReferences();
    if (ownerReferences == null || ownerReferences.isEmpty()) {
      return null;
    }
    String firstUid = null;
    for (OwnerReference ref : ownerReferences) {
      if (ref.getUid() == null) {
        continue;
      }
      if (Boolean.TRUE.equals(ref.getController())) {
        return ref.getUid();
      }
      if (firstUid == null) {
        firstUid = ref.getUid();
      }
    }
    return firstUid;
  }

  private static long attemptIdOf(BaseResource<?, ?, ?, ?, ?> owner) {
    if (owner == null) {
      return 0L;
    }
    BaseStatus<?, ?, ?> status = owner.getStatus();
    if (status == null) {
      return 0L;
    }
    BaseAttemptSummary<?> summary = status.getCurrentAttemptSummary();
    if (summary == null || summary.getAttemptInfo() == null) {
      return 0L;
    }
    return summary.getAttemptInfo().getId();
  }

  private static Duration ceilMillis(long nanos) {
    long millis = nanos / 1_000_000L + (nanos % 1_000_000L > 0L ? 1L : 0L);
    return Duration.ofMillis(Math.max(1L, millis));
  }

  record OwnerKey(String ownerUid, long attemptId) {}

  record ResourceKey(
      String ownerUid, long attemptId, String resourceClass, String namespace, String name) {

    OwnerKey ownerKey() {
      return new OwnerKey(ownerUid, attemptId);
    }
  }

  record TakeResult(long attemptCount, long maxAttempts, int responseCode, Duration remaining) {

    static TakeResult due(long attemptCount) {
      return new TakeResult(attemptCount, 0L, 0, null);
    }

    static TakeResult notDue(
        Duration remaining, long attemptCount, long maxAttempts, int responseCode) {
      return new TakeResult(attemptCount, maxAttempts, responseCode, remaining);
    }

    boolean isDue() {
      return remaining == null;
    }
  }

  private record Entry(
      long attemptCount,
      long maxAttempts,
      long dueAtNanos,
      long recordedAtNanos,
      int responseCode) {

    boolean isStale(long now) {
      return now - recordedAtNanos > STALE_AFTER_NANOS;
    }

    long remainingNanos(long now) {
      return dueAtNanos - now;
    }
  }
}
