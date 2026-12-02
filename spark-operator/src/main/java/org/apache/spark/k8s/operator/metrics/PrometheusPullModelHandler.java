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

package org.apache.spark.k8s.operator.metrics;

import static java.net.HttpURLConnection.HTTP_OK;
import static org.apache.spark.k8s.operator.utils.ProbeUtil.sendMessage;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.DoubleUnaryOperator;

import com.codahale.metrics.Counter;
import com.codahale.metrics.Gauge;
import com.codahale.metrics.Histogram;
import com.codahale.metrics.Meter;
import com.codahale.metrics.MetricRegistry;
import com.codahale.metrics.Snapshot;
import com.codahale.metrics.Timer;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import org.apache.spark.k8s.operator.config.SparkOperatorConf;
import org.apache.spark.k8s.operator.utils.StringUtils;
import org.apache.spark.metrics.sink.PrometheusServlet;

/** Serves as simple Prometheus sink (pull model), presenting metrics snapshot as HttpHandler. */
@Slf4j
public class PrometheusPullModelHandler extends PrometheusServlet implements HttpHandler {
  private static final String EMPTY_RECORD_VALUE = "[]";
  @Getter private final MetricRegistry registry;
  @Getter private final boolean enablePrometheusTextBasedFormat;
  @Getter private final boolean enableSanitizePrometheusMetricsName;

  /**
   * Constructs a new PrometheusPullModelHandler.
   *
   * @param properties Configuration properties.
   * @param registry The MetricRegistry to pull metrics from.
   */
  public PrometheusPullModelHandler(Properties properties, MetricRegistry registry) {
    super(properties, registry);
    this.registry = registry;
    this.enablePrometheusTextBasedFormat =
        SparkOperatorConf.PROMETHEUS_TEXT_BASED_FORMAT_ENABLED.getValue();
    this.enableSanitizePrometheusMetricsName =
        SparkOperatorConf.SANITIZE_PROMETHEUS_METRICS_NAME_ENABLED.getValue();
  }

  /** Starts the Prometheus pull model handler. */
  @Override
  public void start() {
    log.info("PrometheusPullModelHandler started");
  }

  /** Stops the Prometheus pull model handler. */
  @Override
  public void stop() {
    log.info("PrometheusPullModelHandler stopped");
  }

  /**
   * Handles HTTP requests for Prometheus metrics.
   *
   * @param exchange The HttpExchange object.
   * @throws IOException if an I/O error occurs.
   */
  @Override
  public void handle(HttpExchange exchange) throws IOException {
    if (enablePrometheusTextBasedFormat) {
      sendMessage(
          exchange,
          HTTP_OK,
          formatMetricsSnapshot(),
          Map.of("Content-Type", List.of("text/plain; charset=utf-8; version=0.0.4")));
    } else {
      String value = getMetricsSnapshot(null);
      sendMessage(
          exchange,
          HTTP_OK,
          String.join("\n", filterNonEmptyRecords(value)),
          Map.of("Content-Type", List.of("text/plain; charset=utf-8; version=0.0.4")));
    }
  }

  /**
   * Filters out empty metric records from a Prometheus metrics snapshot string.
   *
   * @param metricsSnapshot The raw metrics snapshot string.
   * @return A List of strings containing only non-empty metric records.
   */
  protected List<String> filterNonEmptyRecords(String metricsSnapshot) {
    // filter out empty records which could cause Prometheus invalid syntax exception, e.g:
    // metrics_jvm_threadStates_deadlocks_Number{type="gauges"} []
    // metrics_jvm_threadStates_deadlocks_Value{type="gauges"} []
    String[] records = metricsSnapshot.split("\n");
    List<String> filteredRecords = new ArrayList<>();
    for (String record : records) {
      String[] keyValuePair = record.split(" ");
      if (EMPTY_RECORD_VALUE.equals(keyValuePair[1])) {
        continue;
      }
      filteredRecords.add(record);
    }
    return filteredRecords;
  }

  /**
   * Formats the current metrics snapshot into a Prometheus text-based format.
   *
   * @return A String containing the formatted metrics.
   */
  protected String formatMetricsSnapshot() {
    Map<String, Gauge> gauges = registry.getGauges();
    Map<String, Counter> counters = registry.getCounters();
    Map<String, Histogram> histograms = registry.getHistograms();
    Map<String, Meter> meters = registry.getMeters();
    Map<String, Timer> timers = registry.getTimers();

    StringBuilder stringBuilder = new StringBuilder();

    for (Map.Entry<String, Gauge> entry : gauges.entrySet()) {
      appendIfNotEmpty(stringBuilder, formatGauge(entry.getKey(), entry.getValue()));
    }

    // Counters
    for (Map.Entry<String, Counter> entry : counters.entrySet()) {
      String name = sanitize(entry.getKey()) + "_total";
      Counter counter = entry.getValue();
      appendIfNotEmpty(stringBuilder, formatCounter(name, counter));
    }

    // Histograms
    for (Map.Entry<String, Histogram> entry : histograms.entrySet()) {
      appendIfNotEmpty(stringBuilder, formatHistogram(entry.getKey(), entry.getValue()));
    }

    // Meters
    for (Map.Entry<String, Meter> entry : meters.entrySet()) {
      appendIfNotEmpty(stringBuilder, formatMeter(entry.getKey(), entry.getValue()));
    }

    // Timers (Meter + Histogram in nanoseconds)
    for (Map.Entry<String, Timer> entry : timers.entrySet()) {
      appendIfNotEmpty(stringBuilder, formatTimer(entry.getKey(), entry.getValue()));
    }
    return stringBuilder.toString();
  }

  /**
   * Appends a string value to a StringBuilder if the value is not empty.
   *
   * @param stringBuilder The StringBuilder to append to.
   * @param value The string value to append.
   */
  protected void appendIfNotEmpty(StringBuilder stringBuilder, String value) {
    if (StringUtils.isNotEmpty(value)) {
      stringBuilder.append(value);
    }
  }

  /**
   * Formats a Gauge metric into a Prometheus-compatible string.
   *
   * @param name The name of the gauge.
   * @param gauge The Gauge object.
   * @return A formatted string for the gauge, or null if the gauge is invalid.
   */
  protected String formatGauge(String name, Gauge gauge) {
    if (gauge != null
        && gauge.getValue() instanceof Number
        && !EMPTY_RECORD_VALUE.equals(gauge.getValue())) {
      String formattedName = sanitize(name);
      return "# HELP "
          + formattedName
          + " Gauge metric\n"
          + "# TYPE "
          + formattedName
          + " gauge\n"
          + formattedName
          + ' '
          + gauge.getValue()
          + "\n\n";
    }
    return null;
  }

  /**
   * Formats a Counter metric into a Prometheus-compatible string.
   *
   * @param name The name of the counter.
   * @param counter The Counter object.
   * @return A formatted string for the counter, or null if the counter is invalid.
   */
  protected String formatCounter(String name, Counter counter) {
    if (counter != null) {
      String formattedName = sanitize(name);
      return "# HELP "
          + formattedName
          + " Counter metric\n"
          + "# TYPE "
          + formattedName
          + " counter\n"
          + formattedName
          + " "
          + counter.getCount()
          + "\n\n";
    }
    return null;
  }

  /**
   * Formats a Histogram metric into a Prometheus-compatible string.
   *
   * @param name The name of the histogram.
   * @param histogram The Histogram object.
   * @return A formatted string for the histogram, or null if the histogram is invalid.
   */
  protected String formatHistogram(String name, Histogram histogram) {
    if (histogram == null) {
      return null;
    }
    Snapshot snap = histogram.getSnapshot();
    if (snap != null) {
      String baseName = sanitize(name);
      long count = histogram.getCount();
      // A NanosHistogram records nanoseconds whatever its name is, so its name is kept.
      boolean isNanosByName = !(histogram instanceof NanosHistogram) && baseName.contains("nanos");
      boolean isNanos = histogram instanceof NanosHistogram || isNanosByName;
      if (isNanosByName) {
        baseName = nanosMetricsNameToSeconds(baseName);
      }
      DoubleUnaryOperator toUnit = isNanos ? this::nanosToSeconds : DoubleUnaryOperator.identity();
      // The sum is exported only if it is tracked, see SummingHistogram.
      String sum = "";
      if (histogram instanceof SummingHistogram summingHistogram) {
        sum = baseName + "_sum " + toUnit.applyAsDouble(summingHistogram.getSum()) + "\n";
      }
      return "# HELP "
          + baseName
          + " Histogram metric\n# TYPE "
          + baseName
          + " summary\n"
          + baseName
          + "{quantile=\"0.5\"} "
          + toUnit.applyAsDouble(snap.getMedian())
          + "\n"
          + baseName
          + "{quantile=\"0.75\"} "
          + toUnit.applyAsDouble(snap.get75thPercentile())
          + "\n"
          + baseName
          + "{quantile=\"0.95\"} "
          + toUnit.applyAsDouble(snap.get95thPercentile())
          + "\n"
          + baseName
          + "{quantile=\"0.98\"} "
          + toUnit.applyAsDouble(snap.get98thPercentile())
          + "\n"
          + baseName
          + "{quantile=\"0.99\"} "
          + toUnit.applyAsDouble(snap.get99thPercentile())
          + "\n"
          + baseName
          + "{quantile=\"0.999\"} "
          + toUnit.applyAsDouble(snap.get999thPercentile())
          + "\n"
          + baseName
          + "_count "
          + count
          + "\n"
          + sum
          + "\n";
    }
    return null;
  }

  /**
   * Formats a Meter metric into a Prometheus-compatible string.
   *
   * @param name The name of the meter.
   * @param meter The Meter object.
   * @return A formatted string for the meter, or null if the meter is invalid.
   */
  protected String formatMeter(String name, Meter meter) {
    if (meter != null) {
      String baseName = sanitize(name);
      return "# HELP "
          + baseName
          + "_total Meter count\n# TYPE "
          + baseName
          + "_total counter\n"
          + baseName
          + "_total "
          + meter.getCount()
          + "\n\n# TYPE "
          + baseName
          + "_rate gauge\n"
          + baseName
          + "_m1_rate "
          + meter.getOneMinuteRate()
          + "\n"
          + baseName
          + "_m5_rate "
          + meter.getFiveMinuteRate()
          + "\n"
          + baseName
          + "_m15_rate "
          + meter.getFifteenMinuteRate()
          + "\n\n";
    }
    return null;
  }

  /**
   * Formats a Timer metric into a Prometheus-compatible string.
   *
   * @param name The name of the timer.
   * @param timer The Timer object.
   * @return A formatted string for the timer, or null if the timer is invalid.
   */
  protected String formatTimer(String name, Timer timer) {
    if (timer != null && timer.getSnapshot() != null) {
      String baseName = sanitize(name);
      Snapshot snap = timer.getSnapshot();
      long count = timer.getCount();
      // The sum is exported only if it is tracked, see SummingHistogram.
      String sum = "";
      if (timer instanceof SummingTimer summingTimer) {
        sum = baseName + "_duration_seconds_sum " + nanosToSeconds(summingTimer.getSum()) + "\n";
      }
      return "# HELP "
          + baseName
          + "_duration_seconds Timer summary\n# TYPE "
          + baseName
          + "_duration_seconds summary\n"
          + "\n"
          + baseName
          + "_duration_seconds"
          + "{quantile=\"0.5\"} "
          + nanosToSeconds(snap.getMedian())
          + "\n"
          + baseName
          + "_duration_seconds"
          + "{quantile=\"0.75\"} "
          + nanosToSeconds(snap.get75thPercentile())
          + "\n"
          + baseName
          + "_duration_seconds"
          + "{quantile=\"0.95\"} "
          + nanosToSeconds(snap.get95thPercentile())
          + "\n"
          + baseName
          + "_duration_seconds"
          + "{quantile=\"0.98\"} "
          + nanosToSeconds(snap.get98thPercentile())
          + "\n"
          + baseName
          + "_duration_seconds"
          + "{quantile=\"0.99\"} "
          + nanosToSeconds(snap.get99thPercentile())
          + "\n"
          + baseName
          + "_duration_seconds"
          + "{quantile=\"0.999\"} "
          + nanosToSeconds(snap.get999thPercentile())
          + "\n"
          + baseName
          + "_duration_seconds_count "
          + count
          + "\n"
          + sum
          + "\n# TYPE "
          + baseName
          + " gauge\n"
          + baseName
          + "_count "
          + count
          + "\n"
          + baseName
          + "_m1_rate "
          + timer.getOneMinuteRate()
          + "\n"
          + baseName
          + "_m5_rate "
          + timer.getFiveMinuteRate()
          + "\n"
          + baseName
          + "_m15_rate "
          + timer.getFifteenMinuteRate()
          + "\n\n";
    }
    return null;
  }

  /**
   * Converts nanoseconds to seconds.
   *
   * @param nanos The value in nanoseconds.
   * @return The value in seconds.
   */
  protected double nanosToSeconds(double nanos) {
    return nanos / 1_000_000_000.0;
  }

  /**
   * Sanitizes a metric name to be Prometheus-compatible.
   *
   * @param name The original metric name.
   * @return The sanitized metric name.
   */
  protected String sanitize(String name) {
    if (enableSanitizePrometheusMetricsName) {
      return name.replaceAll("[^a-zA-Z0-9_]", "_").toLowerCase();
    }
    return name;
  }

  /**
   * Converts a metric name containing "_nanos" to "_seconds".
   *
   * @param name The original metric name.
   * @return The converted metric name.
   */
  protected String nanosMetricsNameToSeconds(String name) {
    return name.replaceAll("_nanos", "_seconds");
  }
}
