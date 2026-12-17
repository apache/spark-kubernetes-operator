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

package org.apache.spark.k8s.operator.metrics.source;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import java.util.Properties;

import com.codahale.metrics.Counter;
import com.codahale.metrics.Metric;
import com.codahale.metrics.MetricRegistry;
import io.fabric8.kubernetes.api.model.ConfigMap;
import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.javaoperatorsdk.operator.api.monitoring.Metrics;
import io.javaoperatorsdk.operator.api.reconciler.Constants;
import io.javaoperatorsdk.operator.processing.GroupVersionKind;
import io.javaoperatorsdk.operator.processing.event.Event;
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import io.javaoperatorsdk.operator.processing.event.source.ResourceAction;
import io.javaoperatorsdk.operator.processing.event.source.controller.ResourceEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.apache.spark.k8s.operator.SparkApplication;
import org.apache.spark.k8s.operator.metrics.NanosHistogram;
import org.apache.spark.k8s.operator.metrics.PrometheusPullModelHandler;
import org.apache.spark.util.ManualClock;

class OperatorJosdkMetricsTest {
  private static final String DEFAULT_NAMESPACE = "default";
  private static final String TEST_RESOURCE_NAME = "test1";
  private static final ResourceID resourceId = new ResourceID("spark-pi", "testns");

  private static final Map<String, Object> metadata =
      Map.of(
          Constants.RESOURCE_GVK_KEY,
          GroupVersionKind.gvkFor(SparkApplication.class),
          Constants.CONTROLLER_NAME,
          "test-controller-name");
  private static final String controllerName = "test-controller";

  // The durations of the executions, not in whole milliseconds, so that a duration measured with
  // getTimeMillis() instead of nanoTime() is caught.
  private static final long SUCCESS_NANOS = 10_000_123L;
  private static final long FAILURE_NANOS = 5_000_456L;

  private NanosClock clock;
  private OperatorJosdkMetrics operatorMetrics;

  @BeforeEach
  void setup() {
    // Not at 0, so that a duration which ignores the start time is caught.
    clock = new NanosClock(1_000_000_000L);
    operatorMetrics = new OperatorJosdkMetrics(clock);
  }

  @Test
  void testTimeControllerExecution() throws Exception {
    TestingExecutionBase<SparkApplication> successExecution = new TestingExecutionBase<>();
    operatorMetrics.timeControllerExecution(successExecution);
    Map<String, Metric> metrics = operatorMetrics.metricRegistry().getMetrics();
    assertEquals(4, metrics.size());
    // The execution took about 10 ms, which is recorded with sub-second precision in nanoseconds.
    assertEquals(
        SUCCESS_NANOS, recordedNanos(metrics, "sparkapplication.test-controller.reconcile.both"));
    assertEquals(
        SUCCESS_NANOS,
        recordedNanos(metrics, "sparkapplication.testns.test-controller.reconcile.both"));
    assertTrue(metrics.containsKey("sparkapplication.test-controller.reconcile.success.both"));
    assertTrue(
        metrics.containsKey("sparkapplication.testns.test-controller.reconcile.success.both"));

    FooTestingExecutionBase<SparkApplication> failedExecution = new FooTestingExecutionBase<>();
    Exception e =
        assertThrows(
            NoSuchFieldException.class,
            () -> operatorMetrics.timeControllerExecution(failedExecution));
    assertEquals("Foo exception", e.getMessage());
    assertEquals(8, metrics.size());
    assertEquals(
        FAILURE_NANOS,
        recordedNanos(metrics, "sparkapplication.test-controller.reconcile.failure"));
    assertTrue(
        metrics.containsKey(
            "sparkapplication.test-controller.reconcile.failure.exception"
                + ".nosuchfieldexception"));
    assertEquals(
        FAILURE_NANOS,
        recordedNanos(metrics, "sparkapplication.testns.test-controller.reconcile.failure"));
    assertTrue(
        metrics.containsKey(
            "sparkapplication.testns.test-controller.reconcile.failure."
                + "exception.nosuchfieldexception"));
  }

  @Test
  void testTimeControllerExecutionWithFailingSuccessTypeName() {
    TestingExecutionBase<Object> execution =
        new TestingExecutionBase<>() {
          @Override
          public String successTypeName(Object o) {
            throw new IllegalStateException("No success type");
          }
        };
    Exception e =
        assertThrows(
            IllegalStateException.class, () -> operatorMetrics.timeControllerExecution(execution));
    assertEquals("No success type", e.getMessage());
    // Recorded once as a failure, and not as a success.
    Map<String, Metric> metrics = operatorMetrics.metricRegistry().getMetrics();
    assertEquals(4, metrics.size(), metrics.keySet().toString());
    assertEquals(
        SUCCESS_NANOS,
        recordedNanos(metrics, "sparkapplication.test-controller.reconcile.failure"));
    assertEquals(
        SUCCESS_NANOS,
        recordedNanos(metrics, "sparkapplication.testns.test-controller.reconcile.failure"));
    assertTrue(
        metrics.containsKey(
            "sparkapplication.test-controller.reconcile.failure.exception"
                + ".illegalstateexception"));
    assertTrue(
        metrics.containsKey(
            "sparkapplication.testns.test-controller.reconcile.failure.exception"
                + ".illegalstateexception"));
  }

  @Test
  void testTimeControllerExecutionIsExportedInSeconds() throws Exception {
    // Registered like MetricsSystem#registerSource does, before the histograms are created.
    MetricRegistry registry = new MetricRegistry();
    registry.register(operatorMetrics.sourceName(), operatorMetrics.metricRegistry());
    // A namespace containing "nanos" must not affect the exported name or unit.
    ResourceID nanosNamespaceResourceId = new ResourceID("spark-pi", "team-nanos");
    operatorMetrics.timeControllerExecution(new TestingExecutionBase<>(nanosNamespaceResourceId));
    TestingPrometheusPullModelHandler handler = new TestingPrometheusPullModelHandler(registry);

    String output = handler.snapshot();
    for (String baseName :
        new String[] {
          "operator_sdk_sparkapplication_test_controller_reconcile_both",
          "operator_sdk_sparkapplication_team_nanos_test_controller_reconcile_both"
        }) {
      assertTrue(output.contains("# TYPE " + baseName + " summary\n"), output);
      assertTrue(output.contains(baseName + "{quantile=\"0.5\"} 0.010000123\n"), output);
      assertTrue(output.contains(baseName + "_count 1\n"), output);
      assertTrue(output.contains(baseName + "_sum 0.010000123\n"), output);
    }
    assertFalse(output.contains("team_seconds"), output);
  }

  @Test
  void testReconciliationSucceeded() {
    operatorMetrics.reconciliationSucceeded(buildNamespacedResource(), metadata);
    Map<String, Metric> metrics = operatorMetrics.metricRegistry().getMetrics();
    assertEquals(2, metrics.size());
    assertTrue(metrics.containsKey("configmap.default.reconciliation.finished"));
    assertTrue(metrics.containsKey("configmap.reconciliation.finished"));
    assertEquals(
        1, ((Counter) metrics.get("configmap.default.reconciliation.finished")).getCount());
    assertEquals(1, ((Counter) metrics.get("configmap.reconciliation.finished")).getCount());
  }

  @Test
  void testCleanupDone() {
    operatorMetrics.cleanupDone(resourceId, metadata);
    Map<String, Metric> metrics = operatorMetrics.metricRegistry().getMetrics();
    assertEquals(2, metrics.size());
    assertTrue(metrics.containsKey("sparkapplication.reconciliation.cleanup"));
    assertTrue(metrics.containsKey("sparkapplication.testns.reconciliation.cleanup"));
    assertEquals(1, ((Counter) metrics.get("sparkapplication.reconciliation.cleanup")).getCount());
    assertEquals(
        1, ((Counter) metrics.get("sparkapplication.testns.reconciliation.cleanup")).getCount());
  }

  @Test
  void testReconciliationStartedAndFinished() {
    operatorMetrics.reconciliationStarted(buildNamespacedResource(), metadata);
    Map<String, Metric> metrics = operatorMetrics.metricRegistry().getMetrics();
    assertEquals(2, metrics.size());
    assertTrue(metrics.containsKey("configmap.test-controller-name.reconciliations.executions"));
    assertTrue(
        metrics.containsKey("configmap.default.test-controller-name.reconciliations.executions"));
    operatorMetrics.reconciliationFinished(buildNamespacedResource(), null, metadata);
    assertEquals(3, metrics.size());
    assertTrue(metrics.containsKey("configmap.test-controller-name.reconciliations.queue.size"));
  }

  @Test
  void testSucceededReconciliation() {
    HasMetadata resource = buildNamespacedResource();
    // The order in which JOSDK calls the callbacks for a successful reconciliation
    operatorMetrics.reconciliationSubmitted(resource, null, metadata);
    operatorMetrics.reconciliationStarted(resource, metadata);
    operatorMetrics.reconciliationSucceeded(resource, metadata);
    operatorMetrics.reconciliationFinished(resource, null, metadata);
    Map<String, Metric> metrics = operatorMetrics.metricRegistry().getMetrics();
    assertEquals(0, getCount("configmap.test-controller-name.reconciliations.executions"));
    assertEquals(0, getCount("configmap.default.test-controller-name.reconciliations.executions"));
    assertEquals(0, getCount("configmap.test-controller-name.reconciliations.queue.size"));
    assertEquals(1, getCount("configmap.reconciliation.finished"));
    assertEquals(1, getCount("configmap.default.reconciliation.finished"));
    assertFalse(metrics.containsKey("configmap.reconciliation.failed"));
    assertFalse(metrics.containsKey("configmap.default.reconciliation.failed"));
  }

  @Test
  void testFailedReconciliation() {
    HasMetadata resource = buildNamespacedResource();
    // The order in which JOSDK calls the callbacks for a failed reconciliation, since the operator
    // configures a retry
    operatorMetrics.reconciliationSubmitted(resource, null, metadata);
    operatorMetrics.reconciliationStarted(resource, metadata);
    operatorMetrics.reconciliationFailed(
        resource, null, new IllegalStateException("Reconciliation failed"), metadata);
    operatorMetrics.reconciliationFinished(resource, null, metadata);
    Map<String, Metric> metrics = operatorMetrics.metricRegistry().getMetrics();
    assertEquals(0, getCount("configmap.test-controller-name.reconciliations.executions"));
    assertEquals(0, getCount("configmap.default.test-controller-name.reconciliations.executions"));
    assertEquals(0, getCount("configmap.test-controller-name.reconciliations.queue.size"));
    assertEquals(1, getCount("configmap.reconciliation.failed"));
    assertEquals(1, getCount("configmap.default.reconciliation.failed"));
    assertFalse(metrics.containsKey("configmap.reconciliation.finished"));
    assertFalse(metrics.containsKey("configmap.default.reconciliation.finished"));
  }

  @Test
  void testEventReceived() {
    Event event = new ResourceEvent(ResourceAction.ADDED, resourceId, buildNamespacedResource());
    operatorMetrics.eventReceived(event, metadata);
    Map<String, Metric> metrics = operatorMetrics.metricRegistry().getMetrics();
    assertEquals(2, metrics.size());
    assertTrue(metrics.containsKey("sparkapplication.added.resource.event"));
    assertTrue(metrics.containsKey("sparkapplication.testns.added.resource.event"));
  }

  private static long recordedNanos(Map<String, Metric> metrics, String name) {
    return assertInstanceOf(NanosHistogram.class, metrics.get(name)).getSum();
  }

  /** A ManualClock whose nanoTime() advances independently of getTimeMillis(). */
  private static final class NanosClock extends ManualClock {
    private long nanos;

    NanosClock(long nanos) {
      super(0);
      this.nanos = nanos;
    }

    void advanceNanos(long nanosToAdd) {
      nanos += nanosToAdd;
    }

    @Override
    public long nanoTime() {
      return nanos;
    }
  }

  private static final class TestingPrometheusPullModelHandler
      extends PrometheusPullModelHandler {
    TestingPrometheusPullModelHandler(MetricRegistry registry) {
      super(new Properties(), registry);
    }

    String snapshot() {
      return formatMetricsSnapshot();
    }
  }

  private class TestingExecutionBase<T> implements Metrics.ControllerExecution<T> {
    private final ResourceID executionResourceId;

    TestingExecutionBase() {
      this(resourceId);
    }

    TestingExecutionBase(ResourceID executionResourceId) {
      this.executionResourceId = executionResourceId;
    }

    @Override
    public String controllerName() {
      return controllerName;
    }

    @Override
    public String successTypeName(Object o) {
      return "both";
    }

    @Override
    public ResourceID resourceID() {
      return executionResourceId;
    }

    @Override
    public Map<String, Object> metadata() {
      return metadata;
    }

    @Override
    public String name() {
      return "reconcile";
    }

    @Override
    public T execute() {
      clock.advanceNanos(SUCCESS_NANOS);
      return null;
    }
  }

  private final class FooTestingExecutionBase<T> implements Metrics.ControllerExecution<T> {
    @Override
    public String controllerName() {
      return controllerName;
    }

    @Override
    public String successTypeName(Object o) {
      return "resource";
    }

    @Override
    public ResourceID resourceID() {
      return resourceId;
    }

    @Override
    public Map<String, Object> metadata() {
      return metadata;
    }

    @Override
    public String name() {
      return "reconcile";
    }

    @Override
    public T execute() throws Exception {
      clock.advanceNanos(FAILURE_NANOS);
      throw new NoSuchFieldException("Foo exception");
    }
  }

  private long getCount(String name) {
    return ((Counter) operatorMetrics.metricRegistry().getMetrics().get(name)).getCount();
  }

  private HasMetadata buildNamespacedResource() {
    ConfigMap cm = new ConfigMap();
    cm.setMetadata(
        new ObjectMetaBuilder()
            .withName(TEST_RESOURCE_NAME)
            .withNamespace(DEFAULT_NAMESPACE)
            .build());
    return cm;
  }
}
