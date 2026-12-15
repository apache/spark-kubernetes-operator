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

package org.apache.spark.k8s.operator.reconciler;

import static org.apache.spark.k8s.operator.Constants.DRIVER_SPARK_TEMPLATE_FILE_PROP_KEY;
import static org.apache.spark.k8s.operator.Constants.EXECUTOR_SPARK_TEMPLATE_FILE_PROP_KEY;
import static org.apache.spark.k8s.operator.utils.ModelUtils.overrideDriverTemplateEnabled;
import static org.apache.spark.k8s.operator.utils.ModelUtils.overrideExecutorTemplateEnabled;
import static org.apache.spark.k8s.operator.utils.Utils.sparkAppResourceLabels;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import io.fabric8.kubernetes.api.model.PodTemplateSpec;
import io.fabric8.kubernetes.client.KubernetesClient;
import lombok.extern.slf4j.Slf4j;

import org.apache.spark.k8s.operator.SparkAppResourceSpec;
import org.apache.spark.k8s.operator.SparkAppSubmissionWorker;
import org.apache.spark.k8s.operator.SparkApplication;
import org.apache.spark.k8s.operator.decorators.OwnerResourceDecorator;
import org.apache.spark.k8s.operator.decorators.SecurityContextDecorator;
import org.apache.spark.k8s.operator.kueue.KueuePodSetInfo;
import org.apache.spark.k8s.operator.kueue.KueueWorkloadFactory;
import org.apache.spark.k8s.operator.spec.ApplicationSpec;
import org.apache.spark.k8s.operator.spec.BaseApplicationTemplateSpec;
import org.apache.spark.k8s.operator.utils.ModelUtils;
import org.apache.spark.k8s.operator.utils.ReconcilerUtils;
import org.apache.spark.k8s.operator.utils.ZonePinningUtils;

/** Factory for creating SparkAppResourceSpec objects. */
@Slf4j
public final class SparkAppResourceSpecFactory {

  private SparkAppResourceSpecFactory() {}

  /**
   * Builds a SparkAppResourceSpec for the given SparkApplication with the KueuePodSetInfo which
   * Kueue assigned to the driver and executor pod sets. It is applied to the pod templates, because
   * the executor pods are created by the driver.
   *
   * @param app The SparkApplication.
   * @param client The KubernetesClient.
   * @param worker The SparkAppSubmissionWorker.
   * @param kueuePodSetInfos The KueuePodSetInfo by the pod set name.
   * @return A SparkAppResourceSpec containing the configured resources.
   */
  public static SparkAppResourceSpec buildResourceSpec(
      final SparkApplication app,
      final KubernetesClient client,
      final SparkAppSubmissionWorker worker,
      final Map<String, KueuePodSetInfo> kueuePodSetInfos) {
    SparkApplication appToSubmit =
        kueuePodSetInfos.isEmpty() ? app : applyKueuePodSetInfos(app, kueuePodSetInfos);
    Map<String, String> confOverrides = overrideDependencyConf(appToSubmit);
    SparkAppResourceSpec resourceSpec = worker.getResourceSpec(appToSubmit, client, confOverrides);
    cleanUpTempResourcesForApp(appToSubmit, confOverrides);
    OwnerResourceDecorator decorator = new OwnerResourceDecorator(app, sparkAppResourceLabels(app));
    decorator.decorate(resourceSpec.getConfiguredPod());
    new SecurityContextDecorator().decorate(resourceSpec.getConfiguredPod());
    return resourceSpec;
  }

  /**
   * Returns a copy of the SparkApplication whose driver and executor pod templates have the
   * KueuePodSetInfo, so that the SparkApplication and its Kueue Workload are not changed.
   */
  private static SparkApplication applyKueuePodSetInfos(
      final SparkApplication app, final Map<String, KueuePodSetInfo> kueuePodSetInfos) {
    SparkApplication copy = ReconcilerUtils.clone(app);
    ApplicationSpec spec = copy.getSpec();
    KueuePodSetInfo driverInfo = kueuePodSetInfos.get(KueueWorkloadFactory.PODSET_DRIVER);
    if (driverInfo != null) {
      spec.setDriverSpec(applyKueuePodSetInfo(spec.getDriverSpec(), driverInfo));
    }
    KueuePodSetInfo executorInfo = kueuePodSetInfos.get(KueueWorkloadFactory.PODSET_EXECUTOR);
    if (executorInfo != null) {
      spec.setExecutorSpec(applyKueuePodSetInfo(spec.getExecutorSpec(), executorInfo));
    }
    return copy;
  }

  private static BaseApplicationTemplateSpec applyKueuePodSetInfo(
      final BaseApplicationTemplateSpec templateSpec, final KueuePodSetInfo podSetInfo) {
    BaseApplicationTemplateSpec result =
        templateSpec == null ? new BaseApplicationTemplateSpec() : templateSpec;
    if (result.getPodTemplateSpec() == null) {
      result.setPodTemplateSpec(new PodTemplateSpec());
    }
    podSetInfo.applyTo(result.getPodTemplateSpec());
    return result;
  }

  /**
   * Overrides dependency configurations based on the SparkApplication's spec.
   *
   * @param app The SparkApplication.
   * @return A Map of configuration overrides.
   */
  private static Map<String, String> overrideDependencyConf(final SparkApplication app) {
    Map<String, String> confOverrides = new HashMap<>();
    sparkAppResourceLabels(app)
        .forEach(
            (k, v) -> {
              confOverrides.put("spark.kubernetes.driver.label." + k, v);
              confOverrides.put("spark.kubernetes.driver.service.label." + k, v);
              confOverrides.put("spark.kubernetes.executor.label." + k, v);
            });
    confOverrides.put("spark.kubernetes.namespace", app.getMetadata().getNamespace());
    if (app.getSpec().getSparkConf().containsKey("spark.app.name")) {
      confOverrides.put("spark.app.name", app.getMetadata().getName());
    }
    confOverrides.putAll(
        getOrCreateLocalFileForSpec(
            app, confOverrides, app.getSpec().getDriverSpec(),
            DRIVER_SPARK_TEMPLATE_FILE_PROP_KEY, "-driver-"));
    confOverrides.putAll(
        getOrCreateLocalFileForSpec(
            app, confOverrides, app.getSpec().getExecutorSpec(),
            EXECUTOR_SPARK_TEMPLATE_FILE_PROP_KEY, "-executor-"));
    // After the pod template files, so that a zone conf never replaces the operator's temp file
    ZonePinningUtils.sparkConfOverrides(app).forEach(confOverrides::putIfAbsent);
    return confOverrides;
  }

  /**
   * Cleans up temporary resources created for the SparkApplication.
   *
   * @param app The SparkApplication.
   * @param confOverrides The configuration overrides map.
   */
  private static void cleanUpTempResourcesForApp(
      final SparkApplication app, Map<String, String> confOverrides) {
    if (overrideDriverTemplateEnabled(app.getSpec())) {
      deleteLocalFileFromPathKey(confOverrides, DRIVER_SPARK_TEMPLATE_FILE_PROP_KEY);
    }
    if (overrideExecutorTemplateEnabled(app.getSpec())) {
      deleteLocalFileFromPathKey(confOverrides, EXECUTOR_SPARK_TEMPLATE_FILE_PROP_KEY);
    }
  }

  /**
   * Retrieves a local file from a given path key in the configuration overrides.
   *
   * @param confOverrides The configuration overrides map.
   * @param pathKey The key for the file path.
   * @return An Optional containing the File object if found and valid, otherwise empty.
   */
  private static Optional<File> getLocalFileFromPathKey(
      Map<String, String> confOverrides, String pathKey) {
    if (confOverrides.containsKey(pathKey)) {
      String filePath = confOverrides.get(pathKey);
      if (filePath.startsWith("local") || filePath.startsWith("file") || filePath.startsWith("/")) {
        return Optional.of(new File(filePath));
      }
    }
    return Optional.empty();
  }

  /**
   * Deletes a local file specified by a path key in the configuration overrides.
   *
   * @param confOverrides The configuration overrides map.
   * @param pathKey The key for the file path.
   */
  private static void deleteLocalFileFromPathKey(
      Map<String, String> confOverrides, String pathKey) {
    Optional<File> localFile = Optional.empty();
    boolean deleted = false;
    try {
      localFile = getLocalFileFromPathKey(confOverrides, pathKey);
      if (localFile.isPresent() && localFile.get().exists() && localFile.get().isFile()) {
        deleted = localFile.get().delete();
      } else {
        log.warn("Local temp file not found at {}", pathKey);
      }
    } catch (SecurityException e) {
      log.warn("Failed to delete temp file. Attempting delete upon exit.", e);
    } finally {
      if (!deleted && localFile.isPresent() && localFile.get().exists()) {
        localFile.get().deleteOnExit();
      }
    }
  }

  /**
   * Gets or creates a local file for the given pod template specification.
   *
   * @param app The SparkApplication.
   * @param confOverrides The configuration overrides map.
   * @param templateSpec The BaseApplicationTemplateSpec (driver or executor).
   * @param propKey The configuration property key for the template file path.
   * @param fileSuffix The suffix for the temporary file name (e.g., "-driver-" or "-executor-").
   * @return A Map containing the path to the local file if created or found, otherwise an empty
   *     map.
   */
  private static Map<String, String> getOrCreateLocalFileForSpec(
      final SparkApplication app,
      final Map<String, String> confOverrides,
      final BaseApplicationTemplateSpec templateSpec,
      final String propKey,
      final String fileSuffix) {
    if (templateSpec != null && templateSpec.getPodTemplateSpec() != null) {
      Optional<File> localFile = getLocalFileFromPathKey(confOverrides, propKey);
      if (localFile.isEmpty() || !localFile.get().exists() || !localFile.get().isFile()) {
        String filePath =
            createLocalFileForPodTemplateSpec(
                templateSpec.getPodTemplateSpec(),
                app.getMetadata().getUid() + fileSuffix);
        return Map.of(propKey, filePath);
      }
    }
    return Map.of();
  }

  /**
   * Flushes a PodTemplateSpec to a local temporary file.
   *
   * @param podTemplateSpec The PodTemplateSpec to write to a file.
   * @param tempFilePrefix The prefix for the temporary file name.
   * @return The absolute path to the created temporary file.
   */
  private static String createLocalFileForPodTemplateSpec(
      final PodTemplateSpec podTemplateSpec, final String tempFilePrefix) {
    try {
      File tmpFile = Files.createTempFile(tempFilePrefix, ".json").toFile();
      try (OutputStreamWriter writer =
          new OutputStreamWriter(new FileOutputStream(tmpFile), StandardCharsets.UTF_8)) {
        writer.write(ModelUtils.asJsonString(ModelUtils.getPodFromTemplateSpec(podTemplateSpec)));
      }
      String path = tmpFile.getAbsolutePath();
      if (log.isDebugEnabled()) {
        log.debug("Temp file wrote to {}", tmpFile.getAbsolutePath());
      }
      return path;
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }
}
