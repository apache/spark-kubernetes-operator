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

package org.apache.spark.k8s.operator.config;

import java.io.IOException;
import java.util.Map;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import org.apache.spark.k8s.operator.utils.StringUtils;

class SparkOperatorConfManagerTest {
  @Test
  void testLoadPropertiesFromInitFile() throws IOException {
    String propBackUp = System.getProperty("spark.kubernetes.operator.basePropertyFileName");
    try {
      String propsFilePath =
          SparkOperatorConfManagerTest.class
              .getClassLoader()
              .getResource("spark-operator.properties")
              .getPath();
      System.setProperty("spark.kubernetes.operator.basePropertyFileName", propsFilePath);
      SparkOperatorConfManager confManager = new SparkOperatorConfManager();
      Assertions.assertEquals("bar", confManager.getValue("spark.kubernetes.operator.foo"));
    } finally {
      if (StringUtils.isNotEmpty(propBackUp)) {
        System.setProperty("spark.kubernetes.operator.basePropertyFileName", propBackUp);
      } else {
        System.clearProperty("spark.kubernetes.operator.basePropertyFileName");
      }
    }
  }

  @Test
  void testOverrideProperties() {
    String propBackUp = System.getProperty("spark.kubernetes.operator.foo");
    System.setProperty("spark.kubernetes.operator.foo", "bar");
    try {
      registerDynamicOption("spark.kubernetes.operator.foo");
      SparkOperatorConfManager confManager = new SparkOperatorConfManager();
      Assertions.assertEquals("bar", confManager.getInitialValue("spark.kubernetes.operator.foo"));
      Assertions.assertEquals("bar", confManager.getValue("spark.kubernetes.operator.foo"));

      confManager.refresh(Map.of("spark.kubernetes.operator.foo", "barbar"));
      Assertions.assertEquals("bar", confManager.getInitialValue("spark.kubernetes.operator.foo"));
      Assertions.assertEquals("barbar", confManager.getValue("spark.kubernetes.operator.foo"));

      confManager.refresh(Map.of("spark.kubernetes.operator.foo", "barbarbar"));
      Assertions.assertEquals("bar", confManager.getInitialValue("spark.kubernetes.operator.foo"));
      Assertions.assertEquals("barbarbar", confManager.getValue("spark.kubernetes.operator.foo"));

    } finally {
      if (StringUtils.isNotEmpty(propBackUp)) {
        System.setProperty("spark.kubernetes.operator.foo", propBackUp);
      } else {
        System.clearProperty("spark.kubernetes.operator.foo");
      }
    }
  }

  @Test
  void testGetAll() {
    String propBackUp = System.getProperty("spark.kubernetes.operator.foo");
    System.setProperty("spark.kubernetes.operator.foo", "bar");
    try {
      registerDynamicOption("spark.kubernetes.operator.foo");
      registerDynamicOption("k1");
      registerDynamicOption("k2");
      SparkOperatorConfManager confManager = new SparkOperatorConfManager();
      // Check initial configurations.
      int initialSize = confManager.getAll().size();
      Assertions.assertEquals(initialSize, confManager.initialConfig.size());
      Assertions.assertEquals(0, confManager.configOverrides.size());
      Assertions.assertEquals(0, confManager.metricsConfig.size());
      Assertions.assertEquals(initialSize, confManager.getAll().size());

      // Override existing config
      confManager.refresh(Map.of("spark.kubernetes.operator.foo", "barbar"));
      Assertions.assertEquals(initialSize, confManager.initialConfig.size());
      Assertions.assertEquals(1, confManager.configOverrides.size());
      Assertions.assertEquals(0, confManager.metricsConfig.size());
      Assertions.assertEquals(initialSize, confManager.getAll().size());

      // Override new configs and metrics
      confManager.refresh(Map.of("k1", "v1", "k2", "v2"));
      confManager.metricsConfig.put("m", "v");
      Assertions.assertEquals(initialSize, confManager.initialConfig.size());
      Assertions.assertEquals(2, confManager.configOverrides.size());
      Assertions.assertEquals(1, confManager.metricsConfig.size());
      Assertions.assertEquals(initialSize + 3, confManager.getAll().size());
    } finally {
      if (StringUtils.isNotEmpty(propBackUp)) {
        System.setProperty("spark.kubernetes.operator.foo", propBackUp);
      } else {
        System.clearProperty("spark.kubernetes.operator.foo");
      }
    }
  }

  @Test
  void testRefreshDropsUnknownAndNonOverridableKeys() {
    String overridableKey = "spark.kubernetes.operator.test.overridable";
    String nonOverridableKey = "spark.kubernetes.operator.test.nonOverridable";
    String unknownKey = "spark.kubernetes.operator.test.unknown";
    registerDynamicOption(overridableKey);
    ConfigOption.<String>builder()
        .key(nonOverridableKey)
        .enableDynamicOverride(false)
        .typeParameterClass(String.class)
        .build();

    SparkOperatorConfManager confManager = new SparkOperatorConfManager();
    confManager.refresh(
        Map.of(
            overridableKey, "kept",
            nonOverridableKey, "dropped",
            unknownKey, "dropped"));

    Assertions.assertEquals(1, confManager.configOverrides.size());
    Assertions.assertEquals("kept", confManager.getValue(overridableKey));
    Assertions.assertNull(confManager.getValue(nonOverridableKey));
    Assertions.assertNull(confManager.getValue(unknownKey));
  }

  @Test
  void testEmptyOverrideFallsBackToInitialValue() {
    String key = "spark.kubernetes.operator.test.emptyOverride";
    System.setProperty(key, "initial");
    try {
      registerDynamicOption(key);
      SparkOperatorConfManager confManager = new SparkOperatorConfManager();

      // The empty override is kept by refresh, but getValue treats it as unset.
      confManager.refresh(Map.of(key, ""));
      Assertions.assertEquals("", confManager.configOverrides.getProperty(key));
      Assertions.assertEquals("initial", confManager.getValue(key));

      confManager.refresh(Map.of(key, "override"));
      Assertions.assertEquals("override", confManager.getValue(key));

      confManager.refresh(Map.of());
      Assertions.assertEquals("initial", confManager.getValue(key));
    } finally {
      System.clearProperty(key);
    }
  }

  /** Builds a throwaway {@link ConfigOption} so {@code key} is registered as overridable. */
  private static void registerDynamicOption(String key) {
    ConfigOption.<String>builder()
        .key(key)
        .enableDynamicOverride(true)
        .typeParameterClass(String.class)
        .build();
  }
}
