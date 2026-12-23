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
import static org.junit.jupiter.api.Assertions.fail;

import com.google.auth.Credentials;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import io.grpc.Status;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Checks that the client-level user project reaches Cloud Storage for a Requester Pays bucket.
 *
 * <p>The tests run only when both system properties are set:
 *
 * <ul>
 *   <li>{@code gcs.integration.test.requester-pays.bucket}: a bucket that has Requester Pays
 *       enabled and where the caller can list, read, create, and delete objects.
 *   <li>{@code gcs.integration.test.user-project}: a project on which the caller has {@code
 *       serviceusage.services.use}.
 * </ul>
 *
 * <p>Both the billed client and the control client share the same credentials with any {@code
 * x-goog-user-project} header stripped, so {@code setUserProject} is the only variable between
 * them. Each case repeats the operation without a client user project and expects Cloud Storage to
 * reject the request with {@code userProjectMissing} ({@code 400}) or {@code INVALID_ARGUMENT}. Run
 * with a bucket and caller setup where Cloud Storage enforces Requester Pays (for example, a caller
 * without {@code resourcemanager.projects.createBillingAssignment} on the bucket's project);
 * otherwise the control succeeds and the test fails as inconclusive.
 */
@EnabledIfSystemProperty(
    named = GcsRequesterPaysIntegrationTest.REQUESTER_PAYS_BUCKET_PROPERTY,
    matches = ".+")
@EnabledIfSystemProperty(
    named = GcsRequesterPaysIntegrationTest.USER_PROJECT_PROPERTY,
    matches = ".+")
class GcsRequesterPaysIntegrationTest {

  static final String REQUESTER_PAYS_BUCKET_PROPERTY = "gcs.integration.test.requester-pays.bucket";
  static final String USER_PROJECT_PROPERTY = "gcs.integration.test.user-project";

  private static final byte[] TEST_FILE_CONTENT =
      "requester pays test content".getBytes(StandardCharsets.UTF_8);

  private Storage storage;
  private Credentials credentials;
  private Blob fixture;
  private String bucketName;
  private String userProject;
  private String directory;
  private GcsItemId itemId;

  @BeforeEach
  void setUp() {
    bucketName = System.getProperty(REQUESTER_PAYS_BUCKET_PROPERTY);
    userProject = System.getProperty(USER_PROJECT_PROPERTY);
    StorageOptions options = StorageOptions.getDefaultInstance();
    credentials = withoutQuotaProject(options.getScopedCredentials());
    storage = options.getService();
    directory = "requester-pays-it-" + UUID.randomUUID();
    String objectName = directory + "/file.txt";
    itemId = GcsItemId.builder().setBucketName(bucketName).setObjectName(objectName).build();
    fixture =
        storage.create(
            BlobInfo.newBuilder(BlobId.of(bucketName, objectName)).build(),
            TEST_FILE_CONTENT,
            Storage.BlobTargetOption.doesNotExist(),
            Storage.BlobTargetOption.userProject(userProject));
  }

  @AfterEach
  void tearDown() throws Exception {
    try (Storage cleanup = storage) {
      if (fixture != null) {
        assertThat(
                cleanup.delete(
                    fixture.getBlobId(),
                    Storage.BlobSourceOption.generationMatch(),
                    Storage.BlobSourceOption.userProject(userProject)))
            .isTrue();
      }
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = GcsClientOptions.Protocol.class,
      names = {"HTTP", "BIDI"})
  void listObjectsPage_requesterPaysBucket_returnsObject(GcsClientOptions.Protocol protocol)
      throws IOException {
    GcsItemId directoryId =
        GcsItemId.builder().setBucketName(bucketName).setObjectName(directory + "/").build();

    try (GcsFileSystemImpl fileSystem = createFileSystem(protocol, /* setUserProject= */ true);
        GcsFileSystemImpl control = createFileSystem(protocol, /* setUserProject= */ false)) {
      GcsListPage<GcsItemInfo> page =
          fileSystem.getGcsClient().listObjectsPage(directoryId, GcsListOptions.LIST_DIRECTORY);

      assertThat(listedNames(page)).containsExactly(itemId.getObjectName().get());
      assertMissingUserProject(
          () -> control.getGcsClient().listObjectsPage(directoryId, GcsListOptions.LIST_DIRECTORY));
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = GcsClientOptions.Protocol.class,
      names = {"HTTP", "BIDI"})
  void getGcsItemInfo_requesterPaysBucket_returnsObjectSize(GcsClientOptions.Protocol protocol)
      throws IOException {
    try (GcsFileSystemImpl fileSystem = createFileSystem(protocol, /* setUserProject= */ true);
        GcsFileSystemImpl control = createFileSystem(protocol, /* setUserProject= */ false)) {
      GcsItemInfo itemInfo = fileSystem.getGcsClient().getGcsItemInfo(itemId);

      assertThat(itemInfo.getSize()).isEqualTo((long) TEST_FILE_CONTENT.length);
      assertMissingUserProject(() -> control.getGcsClient().getGcsItemInfo(itemId));
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = GcsClientOptions.Protocol.class,
      names = {"HTTP", "BIDI"})
  void open_requesterPaysBucketWithUnknownSize_readsSizeAndContent(
      GcsClientOptions.Protocol protocol) throws IOException {
    GcsReadOptions readOptions = GcsReadOptions.builder().build();
    try (GcsFileSystemImpl fileSystem = createFileSystem(protocol, /* setUserProject= */ true);
        GcsFileSystemImpl control = createFileSystem(protocol, /* setUserProject= */ false)) {
      try (VectoredSeekableByteChannel channel = fileSystem.open(itemId, readOptions)) {
        assertThat(channel.size()).isEqualTo((long) TEST_FILE_CONTENT.length);
        assertContent(channel);
      }

      // Supply metadata to both channels so a failed size lookup cannot satisfy the read control.
      GcsItemInfo info = GcsClientImpl.fromBlob(fixture);
      try (VectoredSeekableByteChannel channel =
              fileSystem.getGcsClient().openReadChannel(info, readOptions);
          VectoredSeekableByteChannel unbilled =
              control.getGcsClient().openReadChannel(info, readOptions)) {
        assertContent(channel);
        assertMissingUserProject(() -> unbilled.read(ByteBuffer.allocate(TEST_FILE_CONTENT.length)));
      }
    }
  }

  private static void assertContent(VectoredSeekableByteChannel channel) throws IOException {
    ByteBuffer buffer = ByteBuffer.allocate(TEST_FILE_CONTENT.length);
    while (buffer.hasRemaining()) {
      assertThat(channel.read(buffer)).isGreaterThan(0);
    }
    assertThat(buffer.array()).isEqualTo(TEST_FILE_CONTENT);
  }

  private GcsFileSystemImpl createFileSystem(
      GcsClientOptions.Protocol protocol, boolean setUserProject) {
    GcsClientOptions.Builder options = GcsClientOptions.builder().setProtocol(protocol);
    if (setUserProject) {
      options.setUserProject(userProject);
    }
    return new GcsFileSystemImpl(
        credentials, GcsFileSystemOptions.builder().setGcsClientOptions(options.build()).build());
  }

  private static void assertMissingUserProject(Executable request) {
    Exception failure =
        assertThrows(
            Exception.class,
            request,
            "Inconclusive: request succeeded without user-project. Check the credentials' quota"
                + " project and the caller's billing permissions.");
    // Listing and metadata wrap StorageException. A BIDI session can wrap a gRPC status instead.
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof StorageException) {
        StorageException error = (StorageException) cause;
        if (error.getCode() == 400
            && ("userProjectMissing".equalsIgnoreCase(error.getReason())
                || missingProjectMessage(error.getMessage()))) {
          return;
        }
        break;
      }
    }
    Status status = Status.fromThrowable(failure);
    if (status.getCode() == Status.Code.INVALID_ARGUMENT
        && missingProjectMessage(status.getDescription())) {
      return;
    }
    fail("Expected a missing user project error from Cloud Storage", failure);
  }

  private static boolean missingProjectMessage(String message) {
    String text = message == null ? "" : message.toLowerCase(Locale.ROOT);
    return text.contains("userprojectmissing") || text.contains("no user project provided");
  }

  /**
   * Returns a view of {@code delegate} that strips {@code x-goog-user-project} case-insensitively
   * and does not implement {@code QuotaProjectIdProvider}. Inherits {@link Credentials}' default
   * async {@code getRequestMetadata(URI, Executor, RequestMetadataCallback)} so gRPC calls also
   * pass through the filtered {@link Credentials#getRequestMetadata(URI)}.
   */
  private static Credentials withoutQuotaProject(Credentials delegate) {
    return new Credentials() {
      @Override
      public String getAuthenticationType() {
        return delegate.getAuthenticationType();
      }

      @Override
      public String getUniverseDomain() throws IOException {
        return delegate.getUniverseDomain();
      }

      @Override
      public Map<String, List<String>> getRequestMetadata(URI uri) throws IOException {
        Map<String, List<String>> metadata = delegate.getRequestMetadata(uri);
        if (metadata == null || metadata.isEmpty()) {
          return metadata;
        }
        Map<String, List<String>> filtered = new LinkedHashMap<>();
        for (Map.Entry<String, List<String>> entry : metadata.entrySet()) {
          if (!"x-goog-user-project".equalsIgnoreCase(entry.getKey())) {
            filtered.put(entry.getKey(), entry.getValue());
          }
        }
        return filtered;
      }

      @Override
      public boolean hasRequestMetadata() {
        return delegate.hasRequestMetadata();
      }

      @Override
      public boolean hasRequestMetadataOnly() {
        return delegate.hasRequestMetadataOnly();
      }

      @Override
      public void refresh() throws IOException {
        delegate.refresh();
      }
    };
  }

  /** Returns the object names of the listed items. */
  private static List<String> listedNames(GcsListPage<GcsItemInfo> page) {
    List<String> names = new ArrayList<>();
    for (GcsItemInfo item : page.getItems()) {
      names.add(item.getItemId().getObjectName().orElse(""));
    }
    return names;
  }
}
