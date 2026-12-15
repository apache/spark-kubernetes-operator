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

import static java.net.HttpURLConnection.HTTP_CONFLICT;
import static org.apache.spark.k8s.operator.config.SparkOperatorConf.API_RETRY_ATTEMPT_AFTER_SECONDS;
import static org.apache.spark.k8s.operator.config.SparkOperatorConf.API_STATUS_PATCH_MAX_ATTEMPTS;

import java.util.ArrayList;
import java.util.List;
import java.util.SortedMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import lombok.extern.slf4j.Slf4j;

import org.apache.spark.k8s.operator.BaseResource;
import org.apache.spark.k8s.operator.context.BaseContext;
import org.apache.spark.k8s.operator.listeners.BaseStatusListener;
import org.apache.spark.k8s.operator.status.BaseState;
import org.apache.spark.k8s.operator.status.BaseStateSummary;
import org.apache.spark.k8s.operator.status.BaseStatus;

/**
 * Enables additional (extendable) observers for Spark App status. Cache and version locking might
 * be removed in future version as batch app does not expect spec change after submitted.
 *
 * @param <STATUS> The type of the status.
 * @param <CR> The type of the custom resource.
 * @param <LISTENER> The type of the status listener.
 */
@Slf4j
public class StatusRecorder<
    STATUS extends BaseStatus<?, ?, ?>,
    CR extends BaseResource<?, ?, ?, ?, STATUS>,
    LISTENER extends BaseStatusListener<STATUS, CR>> {
  protected final List<LISTENER> statusListeners;
  protected static final ObjectMapper objectMapper = ModelUtils.objectMapper;
  protected final Class<STATUS> statusClass;
  protected final Class<CR> resourceClass;
  protected final ConcurrentHashMap<ResourceID, ObjectNode> statusCache;

  /**
   * Constructs a new StatusRecorder.
   *
   * @param statusListeners A list of status listeners.
   * @param statusClass The Class object for the status type.
   * @param resourceClass The Class object for the custom resource type.
   */
  protected StatusRecorder(
      List<LISTENER> statusListeners, Class<STATUS> statusClass, Class<CR> resourceClass) {
    this.statusListeners = statusListeners;
    this.statusClass = statusClass;
    this.resourceClass = resourceClass;
    this.statusCache = new ConcurrentHashMap<>();
  }

  /**
   * Update the status of the provided kubernetes resource on the k8s cluster. We use patch together
   * with null resourceVersion to try to guarantee that the status update succeeds even if the
   * underlying resource spec was update in the meantime. This is necessary for the correct operator
   * behavior.
   *
   * @param context Context of the resource for which status update should be performed.
   * @param currentStateEventMessage The message of the event about the current state, or null for
   *     the message of that state.
   * @param retryOnConflict Whether a conflict refreshes the resource version and sends the status
   *     again. Otherwise, a conflict is thrown at once, since the status was computed from a stale
   *     copy of the resource.
   */
  private void patchAndStatusWithVersionLocked(
      BaseContext<CR> context, String currentStateEventMessage, boolean retryOnConflict) {
    CR resource = context.getResource();
    KubernetesClient client = context.getClient();
    ObjectNode newStatusNode = objectMapper.convertValue(resource.getStatus(), ObjectNode.class);
    ResourceID resourceId = ResourceID.fromResource(resource);
    ObjectNode previousStatusNode = statusCache.get(resourceId);

    if (newStatusNode.equals(previousStatusNode)) {
      log.debug("No status change.");
      return;
    }

    KubernetesClientException err = null;
    long maxRetry = API_STATUS_PATCH_MAX_ATTEMPTS.getValue();
    for (long i = 1; i <= maxRetry; i++) {
      // We retry the status update maxRetry times to avoid some intermittent connectivity errors
      try {
        CR updated = client.resource(resource).lockResourceVersion().updateStatus();
        resource.getMetadata().setResourceVersion(updated.getMetadata().getResourceVersion());
        err = null;
        break;
      } catch (KubernetesClientException e) {
        if (e.getCode() == HTTP_CONFLICT && !retryOnConflict) {
          throw e;
        }
        log.debug("Error while patching status, retrying {}/{}...", i, maxRetry, e);
        if (e.getCode() == HTTP_CONFLICT) {
          try {
            CR latest = client.resource(resource).get();
            if (latest != null) {
              resource
                  .getMetadata()
                  .setResourceVersion(latest.getMetadata().getResourceVersion());
            }
          } catch (KubernetesClientException refreshEx) {
            log.debug("Failed to refresh resource version", refreshEx);
          }
        }
        try {
          Thread.sleep(TimeUnit.SECONDS.toMillis(API_RETRY_ATTEMPT_AFTER_SECONDS.getValue()));
        } catch (InterruptedException ie) {
          log.debug("Interrupted during retry sleep", ie);
        }
        err = e;
      }
    }

    if (err != null) {
      throw err;
    }

    statusCache.put(resourceId, newStatusNode);
    STATUS prevStatus = objectMapper.convertValue(previousStatusNode, statusClass);
    statusListeners.forEach(
        listener -> {
          listener.listenStatus(resource, prevStatus, resource.getStatus());
        });
    recordTransitionEvents(context, prevStatus, resource.getStatus(), currentStateEventMessage);
  }

  /**
   * Publishes events when the resource has just transitioned into new states.
   *
   * <p>This is the seam where every state transition surfaces, including the failures users
   * actually hit: every reconcile step turns a rejected submission, a failed validation or an
   * expired timeout into a state rather than throwing, so the reconciler error hooks never see
   * them. Reaching this point means the patch succeeded and the status genuinely changed. The
   * current state is compared as well, so a status change that keeps the current state, such as
   * an attempt summary update, does not publish again.
   *
   * <p>A single patch can carry more than one transition, for instance when a driver pod is
   * observed as both started and ready. Each state appended since the previous status is published
   * in order, while a state whose summary equals the one right before it in the same patch is
   * skipped.
   *
   * <p>The event type follows {@link EventUtils#eventTypeOf(BaseStateSummary)}. The state name is
   * used as both reason and dedup key, so an app that keeps re-entering the same state bumps the
   * count on one Event instead of accumulating one per attempt. The message is the state message,
   * unless a message is given for the event about the current state.
   *
   * @param context Context of the resource whose status has just been patched.
   * @param prevStatus The status before the patch, may be null.
   * @param status The status that was persisted.
   * @param currentStateEventMessage The message of the event about the current state, or null for
   *     the message of that state.
   */
  private void recordTransitionEvents(
      BaseContext<CR> context, STATUS prevStatus, STATUS status, String currentStateEventMessage) {
    BaseState<?> currentState = status.getCurrentState();
    if (currentState == null
        || (prevStatus != null && currentState.equals(prevStatus.getCurrentState()))) {
      return;
    }
    Object lastSummary = null;
    for (BaseState<?> state : newStatesSince(prevStatus, status)) {
      Object summary = state.getCurrentStateSummary();
      if (summary instanceof BaseStateSummary stateSummary && !summary.equals(lastSummary)) {
        String message =
            currentStateEventMessage != null && state.equals(currentState)
                ? currentStateEventMessage
                : state.getMessage();
        EventUtils.record(
            context.getEventRecorder(),
            EventUtils.eventTypeOf(stateSummary),
            stateSummary.name(),
            StringUtils.isBlank(message) ? stateSummary.name() : message);
      }
      lastSummary = summary;
    }
  }

  /**
   * Returns the states appended to the transition history since the previous status, in order.
   * History keys keep increasing even when the history is trimmed, so the entries after the last
   * key of the previous history are the new ones. Falls back to the current state when there is no
   * previous history or no such entry, for instance when the status is reset.
   *
   * @param prevStatus The status before the patch, may be null.
   * @param status The status that was persisted.
   * @return The new states, never empty.
   */
  private List<BaseState<?>> newStatesSince(STATUS prevStatus, STATUS status) {
    SortedMap<Long, ? extends BaseState<?>> history = status.getStateTransitionHistory();
    if (prevStatus != null
        && history != null
        && prevStatus.getStateTransitionHistory() != null
        && !prevStatus.getStateTransitionHistory().isEmpty()) {
      long prevLastKey = prevStatus.getStateTransitionHistory().lastKey();
      List<BaseState<?>> newStates = new ArrayList<>(history.tailMap(prevLastKey + 1).values());
      if (!newStates.isEmpty()) {
        return newStates;
      }
    }
    return List.of(status.getCurrentState());
  }

  /**
   * Persists the new status of the resource to the Kubernetes cluster.
   *
   * @param context The BaseContext containing the resource and client.
   * @param newStatus The new status to persist.
   * @return true if the status is successfully patched.
   */
  public boolean persistStatus(BaseContext<CR> context, STATUS newStatus) {
    return persistStatus(context, newStatus, null);
  }

  /**
   * Persists the new status of the resource to the Kubernetes cluster, like {@link
   * #persistStatus(BaseContext, BaseStatus)}, but publishes the given message in place of the
   * message of the current state in the event about the transition into it. It is meant for a
   * state message which is too detailed for an event, such as one which carries a stack trace,
   * since events typically reach more readers than the resource status, e.g. through the built-in
   * {@code view} ClusterRole or an event exporter.
   *
   * @param context The BaseContext containing the resource and client.
   * @param newStatus The new status to persist.
   * @param currentStateEventMessage The message of the event about the current state, or null for
   *     the message of that state.
   * @return true if the status is successfully patched.
   */
  public boolean persistStatus(
      BaseContext<CR> context, STATUS newStatus, String currentStateEventMessage) {
    try {
      context.getResource().setStatus(newStatus);
      patchAndStatusWithVersionLocked(context, currentStateEventMessage, true);
      return true;
    } catch (KubernetesClientException e) {
      log.error("Error while persisting status to {}", newStatus, e);
      if (!ReconcilerUtils.isTransientError(e)) {
        EventUtils.warn(
            context.getEventRecorder(),
            EventUtils.REASON_STATUS_UPDATE_FAILED,
            "Failed to update status, the reported status may be stale. " + EventUtils.describe(e));
      }
      return false;
    }
  }

  /**
   * Persists the new status of the resource to the Kubernetes cluster, like {@link
   * #persistStatus(BaseContext, BaseStatus)}, unless the resource changed since it was read. A
   * conflict means that the new status was computed from a stale copy of the resource, e.g. one
   * which an informer seeds and which misses the latest status, so it is not sent again over the
   * latest status, and the caller computes it again from the latest copy in a later reconciliation.
   * It is meant for a status which is derived from the resource and its pods, like the executors of
   * an application, rather than for a state transition.
   *
   * @param context The BaseContext containing the resource and client.
   * @param newStatus The new status to persist.
   * @return true if the status is successfully patched, false on a conflict or another failure.
   */
  public boolean persistStatusUnlessConflict(BaseContext<CR> context, STATUS newStatus) {
    try {
      context.getResource().setStatus(newStatus);
      patchAndStatusWithVersionLocked(context, null, false);
      return true;
    } catch (KubernetesClientException e) {
      if (e.getCode() == HTTP_CONFLICT) {
        log.debug("The resource changed since it was read, the status is not written", e);
      } else {
        log.error("Error while persisting status to {}", newStatus, e);
      }
      return false;
    }
  }

  /**
   * Update the custom resource status based on the in-memory cached to ensure that any status
   * updates that we made previously are always visible in the reconciliation loop. This is required
   * due to our custom status patching logic.
   *
   * <p>If the cache doesn't have a status stored, we do no update. This happens when the operator
   * reconciles a resource for the first time after a restart.
   *
   * @param resource Resource for which the status should be updated from the cache.
   */
  public void updateStatusFromCache(CR resource) {
    ResourceID key = ResourceID.fromResource(resource);
    Object cachedStatus = statusCache.get(key);
    if (cachedStatus != null) {
      resource.setStatus(objectMapper.convertValue(cachedStatus, statusClass));
    } else {
      // Initialize cache with current status copy
      statusCache.put(key, objectMapper.convertValue(resource.getStatus(), ObjectNode.class));
    }
  }

  /**
   * Removes the cached status for a given custom resource.
   *
   * @param resource The custom resource for which to remove the cached status.
   */
  public void removeCachedStatus(CR resource) {
    statusCache.remove(ResourceID.fromResource(resource));
  }
}
