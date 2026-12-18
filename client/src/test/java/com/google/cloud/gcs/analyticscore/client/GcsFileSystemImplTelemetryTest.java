/*
 * Copyright 2026 Google LLC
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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.cloud.gcs.analyticscore.client.auth.AuthType;
import com.google.cloud.gcs.analyticscore.client.auth.GcsAuthOptions;
import com.google.cloud.gcs.analyticscore.common.GcsAnalyticsCoreTelemetryConstants;
import com.google.cloud.gcs.analyticscore.common.telemetry.MetricKey;
import com.google.cloud.gcs.analyticscore.common.telemetry.Operation;
import com.google.cloud.gcs.analyticscore.common.telemetry.OperationListener;
import com.google.cloud.gcs.analyticscore.common.telemetry.Telemetry;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.common.base.Suppliers;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class GcsFileSystemImplTelemetryTest {

  private String bucketName;
  private ExecutorService readExecutor;
  private CapturingOperationListener listener;
  private GcsFileSystemImpl fileSystem;

  @BeforeEach
  void setUp() {
    bucketName = "telemetry-dir-ops-" + UUID.randomUUID();
    readExecutor = Executors.newCachedThreadPool();
    listener = new CapturingOperationListener();
    Telemetry telemetry = new Telemetry(List.of(listener));
    GcsFileSystemOptions options =
        GcsFileSystemOptions.builder()
            .setGcsClientOptions(
                GcsClientOptions.builder().setProjectId("telemetry-project").build())
            .setGcsAuthOptions(
                GcsAuthOptions.builder().setAuthType(AuthType.UNAUTHENTICATED).build())
            .build();
    AnalyticsCacheManager cacheManager =
        new AnalyticsCacheManager(
            options.getGcsCacheOptions(), options.getGcsPrefetchOptions(), telemetry);
    FakeGcsClientImpl fakeClient =
        new FakeGcsClientImpl(
            options.getGcsClientOptions(),
            Suppliers.ofInstance(readExecutor),
            telemetry,
            cacheManager.getBucketPropertiesCache());
    fileSystem = new GcsFileSystemImpl(fakeClient, options, telemetry, cacheManager);
  }

  @AfterEach
  void tearDown() {
    if (fileSystem != null) {
      fileSystem.close();
    }
    if (readExecutor != null) {
      readExecutor.shutdownNow();
    }
    for (Blob blob : FakeGcsClientImpl.storage.list(bucketName).iterateAll()) {
      FakeGcsClientImpl.storage.delete(blob.getBlobId());
    }
  }

  @FunctionalInterface
  private interface FsOperation {
    void run(GcsFileSystem fs, String bucket) throws IOException;
  }

  private static Stream<Arguments> successfulOperations() {
    return Stream.of(
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Operation.GET_FILE_INFO,
            GcsAnalyticsCoreTelemetryConstants.Metric.GET_FILE_INFO_DURATION,
            (FsOperation)
                (fs, bucket) -> {
                  createBlob(bucket, "alpha-get.txt", "alpha-data");
                  fs.getFileInfo(itemId(bucket, "alpha-get.txt"));
                }),
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Operation.GET_FILE_INFO_OBJECT,
            GcsAnalyticsCoreTelemetryConstants.Metric.GET_FILE_INFO_OBJECT_DURATION,
            (FsOperation)
                (fs, bucket) -> {
                  createBlob(bucket, "alpha-get-obj.txt", "alpha-obj-data");
                  fs.getFileInfoObject(itemId(bucket, "alpha-get-obj.txt"));
                }),
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Operation.LIST_FILE_INFO,
            GcsAnalyticsCoreTelemetryConstants.Metric.LIST_FILE_INFO_DURATION,
            (FsOperation)
                (fs, bucket) -> {
                  createBlob(bucket, "beta-dir/child.txt", "beta-data");
                  fs.listFileInfo(itemId(bucket, "beta-dir/"));
                }),
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Operation.MKDIRS,
            GcsAnalyticsCoreTelemetryConstants.Metric.MKDIRS_DURATION,
            (FsOperation) (fs, bucket) -> fs.mkdirs(itemId(bucket, "gamma-dir/"))),
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Operation.DELETE,
            GcsAnalyticsCoreTelemetryConstants.Metric.DELETE_DURATION,
            (FsOperation)
                (fs, bucket) -> {
                  createBlob(bucket, "delta-delete.txt", "delta-data");
                  fs.delete(itemId(bucket, "delta-delete.txt"), false);
                }),
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Operation.RENAME,
            GcsAnalyticsCoreTelemetryConstants.Metric.RENAME_DURATION,
            (FsOperation)
                (fs, bucket) -> {
                  createBlob(bucket, "epsilon-src.txt", "epsilon-data");
                  fs.rename(
                      itemId(bucket, "epsilon-src.txt"),
                      itemId(bucket, "zeta-dst.txt"),
                      GcsRenameOptions.DEFAULT);
                }));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("successfulOperations")
  void directoryOperation_success_recordsOperationAndDuration(
      GcsAnalyticsCoreTelemetryConstants.Operation expectedOperation,
      GcsAnalyticsCoreTelemetryConstants.Metric expectedMetric,
      FsOperation action)
      throws IOException {
    action.run(fileSystem, bucketName);

    assertSingleOperationRecorded(listener, expectedOperation, expectedMetric);
  }

  private static Stream<Arguments> failingOperations() {
    return Stream.of(
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Operation.GET_FILE_INFO,
            GcsAnalyticsCoreTelemetryConstants.Metric.GET_FILE_INFO_DURATION,
            FileNotFoundException.class,
            (FsOperation) (fs, bucket) -> fs.getFileInfo(itemId(bucket, "missing-get.txt"))),
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Operation.GET_FILE_INFO_OBJECT,
            GcsAnalyticsCoreTelemetryConstants.Metric.GET_FILE_INFO_OBJECT_DURATION,
            FileNotFoundException.class,
            (FsOperation)
                (fs, bucket) -> fs.getFileInfoObject(itemId(bucket, "missing-get-obj.txt"))),
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Operation.LIST_FILE_INFO,
            GcsAnalyticsCoreTelemetryConstants.Metric.LIST_FILE_INFO_DURATION,
            FileNotFoundException.class,
            (FsOperation) (fs, bucket) -> fs.listFileInfo(itemId(bucket, "missing-dir/"))),
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Operation.MKDIRS,
            GcsAnalyticsCoreTelemetryConstants.Metric.MKDIRS_DURATION,
            FileAlreadyExistsException.class,
            (FsOperation)
                (fs, bucket) -> {
                  createBlob(bucket, "conflict-parent", "existing-content");
                  fs.mkdirs(itemId(bucket, "conflict-parent/child/"));
                }),
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Operation.DELETE,
            GcsAnalyticsCoreTelemetryConstants.Metric.DELETE_DURATION,
            FileNotFoundException.class,
            (FsOperation) (fs, bucket) -> fs.delete(itemId(bucket, "missing-delete.txt"), false)),
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Operation.RENAME,
            GcsAnalyticsCoreTelemetryConstants.Metric.RENAME_DURATION,
            FileNotFoundException.class,
            (FsOperation)
                (fs, bucket) ->
                    fs.rename(
                        itemId(bucket, "missing-src.txt"),
                        itemId(bucket, "target-dst.txt"),
                        GcsRenameOptions.DEFAULT)));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("failingOperations")
  void directoryOperation_failure_propagatesExceptionAndRecordsDuration(
      GcsAnalyticsCoreTelemetryConstants.Operation expectedOperation,
      GcsAnalyticsCoreTelemetryConstants.Metric expectedMetric,
      Class<? extends Throwable> expectedException,
      FsOperation action) {
    assertThrows(expectedException, () -> action.run(fileSystem, bucketName));

    assertSingleOperationRecorded(listener, expectedOperation, expectedMetric);
  }

  private static Stream<Arguments> delegatingOverloads() {
    return Stream.of(
        Arguments.of(
            "getFileInfo(URI)",
            GcsAnalyticsCoreTelemetryConstants.Operation.GET_FILE_INFO,
            GcsAnalyticsCoreTelemetryConstants.Metric.GET_FILE_INFO_DURATION,
            (FsOperation)
                (fs, bucket) -> {
                  createBlob(bucket, "uri-get.txt", "get-bytes");
                  fs.getFileInfo(gcsUri(bucket, "uri-get.txt"));
                }),
        Arguments.of(
            "getFileInfoObject(URI)",
            GcsAnalyticsCoreTelemetryConstants.Operation.GET_FILE_INFO_OBJECT,
            GcsAnalyticsCoreTelemetryConstants.Metric.GET_FILE_INFO_OBJECT_DURATION,
            (FsOperation)
                (fs, bucket) -> {
                  createBlob(bucket, "uri-get-obj.txt", "get-obj-bytes");
                  fs.getFileInfoObject(gcsUri(bucket, "uri-get-obj.txt"));
                }),
        Arguments.of(
            "listFileInfo(URI)",
            GcsAnalyticsCoreTelemetryConstants.Operation.LIST_FILE_INFO,
            GcsAnalyticsCoreTelemetryConstants.Metric.LIST_FILE_INFO_DURATION,
            (FsOperation)
                (fs, bucket) -> {
                  createBlob(bucket, "uri-dir/item.txt", "list-bytes");
                  fs.listFileInfo(gcsUri(bucket, "uri-dir/"));
                }),
        Arguments.of(
            "mkdirs(URI)",
            GcsAnalyticsCoreTelemetryConstants.Operation.MKDIRS,
            GcsAnalyticsCoreTelemetryConstants.Metric.MKDIRS_DURATION,
            (FsOperation) (fs, bucket) -> fs.mkdirs(gcsUri(bucket, "uri-mkdirs/"))),
        Arguments.of(
            "delete(URI, boolean)",
            GcsAnalyticsCoreTelemetryConstants.Operation.DELETE,
            GcsAnalyticsCoreTelemetryConstants.Metric.DELETE_DURATION,
            (FsOperation)
                (fs, bucket) -> {
                  createBlob(bucket, "uri-delete.txt", "delete-bytes");
                  fs.delete(gcsUri(bucket, "uri-delete.txt"), false);
                }),
        Arguments.of(
            "rename(URI, URI)",
            GcsAnalyticsCoreTelemetryConstants.Operation.RENAME,
            GcsAnalyticsCoreTelemetryConstants.Metric.RENAME_DURATION,
            (FsOperation)
                (fs, bucket) -> {
                  createBlob(bucket, "uri-rename-src.txt", "rename-bytes");
                  fs.rename(
                      gcsUri(bucket, "uri-rename-src.txt"), gcsUri(bucket, "uri-rename-dst.txt"));
                }),
        Arguments.of(
            "rename(URI, URI, GcsRenameOptions)",
            GcsAnalyticsCoreTelemetryConstants.Operation.RENAME,
            GcsAnalyticsCoreTelemetryConstants.Metric.RENAME_DURATION,
            (FsOperation)
                (fs, bucket) -> {
                  createBlob(bucket, "uri-opt-src.txt", "rename-opt-bytes");
                  fs.rename(
                      gcsUri(bucket, "uri-opt-src.txt"),
                      gcsUri(bucket, "uri-opt-dst.txt"),
                      GcsRenameOptions.DEFAULT);
                }),
        Arguments.of(
            "rename(GcsItemId, GcsItemId)",
            GcsAnalyticsCoreTelemetryConstants.Operation.RENAME,
            GcsAnalyticsCoreTelemetryConstants.Metric.RENAME_DURATION,
            (FsOperation)
                (fs, bucket) -> {
                  createBlob(bucket, "id-rename-src.txt", "id-rename-bytes");
                  fs.rename(
                      itemId(bucket, "id-rename-src.txt"), itemId(bucket, "id-rename-dst.txt"));
                }));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("delegatingOverloads")
  void directoryOperation_delegatingOverload_recordsSingleOperation(
      String overloadName,
      GcsAnalyticsCoreTelemetryConstants.Operation expectedOperation,
      GcsAnalyticsCoreTelemetryConstants.Metric expectedMetric,
      FsOperation action)
      throws IOException {
    action.run(fileSystem, bucketName);

    assertSingleOperationRecorded(listener, expectedOperation, expectedMetric);
  }

  private static Stream<Arguments> invalidArgumentOperations() {
    return Stream.of(
        Arguments.of(
            "getFileInfo(null)",
            NullPointerException.class,
            (FsOperation) (fs, bucket) -> fs.getFileInfo((GcsItemId) null)),
        Arguments.of(
            "getFileInfoObject(null)",
            NullPointerException.class,
            (FsOperation) (fs, bucket) -> fs.getFileInfoObject((GcsItemId) null)),
        Arguments.of(
            "getFileInfoObject(directory)",
            IllegalArgumentException.class,
            (FsOperation) (fs, bucket) -> fs.getFileInfoObject(itemId(bucket, "dir-invalid/"))),
        Arguments.of(
            "getFileInfoObject(bucket)",
            IllegalArgumentException.class,
            (FsOperation)
                (fs, bucket) ->
                    fs.getFileInfoObject(GcsItemId.builder().setBucketName(bucket).build())),
        Arguments.of(
            "listFileInfo(null)",
            NullPointerException.class,
            (FsOperation) (fs, bucket) -> fs.listFileInfo((GcsItemId) null)),
        Arguments.of(
            "listFileInfo(ROOT)",
            UnsupportedOperationException.class,
            (FsOperation) (fs, bucket) -> fs.listFileInfo(GcsItemId.ROOT)),
        Arguments.of(
            "mkdirs(null)",
            NullPointerException.class,
            (FsOperation) (fs, bucket) -> fs.mkdirs((GcsItemId) null)),
        Arguments.of(
            "mkdirs(leading-slash)",
            IllegalArgumentException.class,
            (FsOperation) (fs, bucket) -> fs.mkdirs(itemId(bucket, "/invalid-dir/"))),
        Arguments.of(
            "delete(null)",
            NullPointerException.class,
            (FsOperation) (fs, bucket) -> fs.delete((GcsItemId) null, false)),
        Arguments.of(
            "delete(ROOT)",
            IllegalArgumentException.class,
            (FsOperation) (fs, bucket) -> fs.delete(GcsItemId.ROOT, false)),
        Arguments.of(
            "rename(null src)",
            NullPointerException.class,
            (FsOperation)
                (fs, bucket) ->
                    fs.rename(null, itemId(bucket, "dst.txt"), GcsRenameOptions.DEFAULT)),
        Arguments.of(
            "rename(ROOT src)",
            IllegalArgumentException.class,
            (FsOperation)
                (fs, bucket) ->
                    fs.rename(GcsItemId.ROOT, itemId(bucket, "dst.txt"), GcsRenameOptions.DEFAULT)),
        Arguments.of(
            "rename(cross-bucket)",
            UnsupportedOperationException.class,
            (FsOperation)
                (fs, bucket) ->
                    fs.rename(
                        itemId(bucket, "src.txt"),
                        itemId(bucket + "-other", "dst.txt"),
                        GcsRenameOptions.DEFAULT)));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("invalidArgumentOperations")
  void directoryOperation_invalidArguments_doesNotRecordTelemetry(
      String caseName, Class<? extends Throwable> expectedException, FsOperation action) {
    assertThrows(expectedException, () -> action.run(fileSystem, bucketName));

    assertNoOperationRecorded(listener);
  }

  @Test
  void mkdirs_root_recordsOperationAndDuration() throws IOException {
    fileSystem.mkdirs(GcsItemId.ROOT);

    assertSingleOperationRecorded(
        listener,
        GcsAnalyticsCoreTelemetryConstants.Operation.MKDIRS,
        GcsAnalyticsCoreTelemetryConstants.Metric.MKDIRS_DURATION);
  }

  static void assertNoOperationRecorded(CapturingOperationListener listener) {
    assertThat(listener.startedOperations).isEmpty();
    assertThat(listener.endedOperations).isEmpty();
    assertThat(listener.endedMetrics).isEmpty();
  }

  static void assertSingleOperationRecorded(
      CapturingOperationListener listener,
      GcsAnalyticsCoreTelemetryConstants.Operation expectedOperation,
      GcsAnalyticsCoreTelemetryConstants.Metric expectedMetric) {
    assertThat(listener.startedOperations).hasSize(1);
    assertThat(listener.endedOperations).hasSize(1);
    assertThat(listener.startedOperations.get(0).getName()).isEqualTo(expectedOperation.name());
    assertThat(listener.endedOperations.get(0).getName()).isEqualTo(expectedOperation.name());
    assertThat(listener.endedOperations.get(0).getAttributes()).isEmpty();
    MetricKey expectedKey = MetricKey.builder().setMetric(expectedMetric).build();
    assertThat(listener.endedMetrics).hasSize(1);
    assertThat(listener.endedMetrics.get(0)).containsKey(expectedKey);
    assertThat(listener.endedMetrics.get(0).get(expectedKey)).isAtLeast(0L);
  }

  private static GcsItemId itemId(String bucket, String objectName) {
    return GcsItemId.builder().setBucketName(bucket).setObjectName(objectName).build();
  }

  private static URI gcsUri(String bucket, String objectName) {
    return URI.create("gs://" + bucket + "/" + objectName);
  }

  private static void createBlob(String bucket, String objectName, String content) {
    FakeGcsClientImpl.storage.create(
        BlobInfo.newBuilder(BlobId.of(bucket, objectName)).build(),
        content.getBytes(StandardCharsets.UTF_8));
  }

  static final class CapturingOperationListener implements OperationListener {
    final List<Operation> startedOperations = new CopyOnWriteArrayList<>();
    final List<Operation> endedOperations = new CopyOnWriteArrayList<>();
    final List<Map<MetricKey, Long>> endedMetrics = new CopyOnWriteArrayList<>();

    @Override
    public void onOperationStart(Operation operation) {
      startedOperations.add(operation);
    }

    @Override
    public void onOperationEnd(Operation operation, Map<MetricKey, Long> metrics) {
      endedOperations.add(operation);
      endedMetrics.add(Map.copyOf(metrics));
    }
  }
}
