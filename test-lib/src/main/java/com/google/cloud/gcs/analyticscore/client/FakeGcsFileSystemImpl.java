/*
 * Copyright 2025 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.gcs.analyticscore.client;

import com.google.cloud.gcs.analyticscore.common.cache.AnalyticsCache;
import com.google.cloud.gcs.analyticscore.common.telemetry.Telemetry;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class FakeGcsFileSystemImpl extends GcsFileSystemImpl {
  public FakeGcsFileSystemImpl(GcsFileSystemOptions fileSystemOptions) {
    this(fileSystemOptions, Telemetry.create(ImmutableList.of()));
  }

  private FakeGcsFileSystemImpl(GcsFileSystemOptions fileSystemOptions, Telemetry telemetry) {
    this(
        fileSystemOptions,
        telemetry,
        new AnalyticsCacheManager(
            fileSystemOptions.getGcsCacheOptions(),
            fileSystemOptions.getGcsPrefetchOptions(),
            telemetry));
  }

  private FakeGcsFileSystemImpl(
      GcsFileSystemOptions fileSystemOptions,
      Telemetry telemetry,
      AnalyticsCacheManager cacheManager) {
    super(
        initializeGcsClient(fileSystemOptions, telemetry, cacheManager.getBucketPropertiesCache()),
        fileSystemOptions,
        telemetry,
        cacheManager);
  }

  private static GcsClient initializeGcsClient(
      GcsFileSystemOptions options,
      Telemetry telemetry,
      AnalyticsCache<String, BucketProperties> bucketPropertiesCache) {
    Supplier<ExecutorService> executorServiceSupplier =
        Suppliers.ofInstance(Executors.newCachedThreadPool());
    return new FakeGcsClientImpl(
        options.getGcsClientOptions(), executorServiceSupplier, telemetry, bucketPropertiesCache);
  }
}
