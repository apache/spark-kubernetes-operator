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

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.client.KubernetesClientException;
import lombok.Getter;

/**
 * Thrown by {@link ReconcilerUtils#getOrCreateSecondaryResource} when a retryable create failure
 * requires a backoff delay longer than {@code
 * spark.kubernetes.operator.api.secondaryResourceCreateMaxBlockingDelayMillis}, or when a reconcile
 * arrives before a previously parked retry is due. Rather than blocking the reconciler thread with
 * {@link Thread#sleep} for the duration of the wait (which starves other resources sharing the
 * fixed reconciler pool), the caller is expected to requeue the reconciliation after {@link
 * #getRequeueAfter()}.
 */
@Getter
public final class SecondaryResourceBackoffException extends RuntimeException {

  private final Duration requeueAfter;

  SecondaryResourceBackoffException(
      HasMetadata resource,
      Duration requeueAfter,
      long attemptCount,
      long maxAttempts,
      KubernetesClientException cause) {
    super(
        buildMessage(resource, requeueAfter, cause.getCode(), attemptCount, maxAttempts),
        cause);
    this.requeueAfter = requeueAfter;
  }

  SecondaryResourceBackoffException(
      HasMetadata resource,
      Duration requeueAfter,
      int responseCode,
      long attemptCount,
      long maxAttempts) {
    super(buildMessage(resource, requeueAfter, responseCode, attemptCount, maxAttempts));
    this.requeueAfter = requeueAfter;
  }

  private static String buildMessage(
      HasMetadata resource,
      Duration requeueAfter,
      int responseCode,
      long attemptCount,
      long maxAttempts) {
    return "Backing off "
        + requeueAfter
        + " before retrying creation of resource with kind: "
        + resource.getKind()
        + ", name: "
        + resource.getMetadata().getName()
        + " (responseCode: "
        + responseCode
        + ", attempt "
        + attemptCount
        + "/"
        + maxAttempts
        + ")";
  }
}
