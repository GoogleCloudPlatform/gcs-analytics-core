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

import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Checks that the client-level user project reaches Cloud Storage for a Requester Pays bucket.
 *
 * <p>The tests run only when both system properties are set:
 *
 * <ul>
 *   <li>{@code gcs.integration.test.requester-pays.bucket}: a bucket that has Requester Pays
 *       enabled and that the caller can read and write.
 *   <li>{@code gcs.integration.test.user-project}: a project on which the caller has {@code
 *       serviceusage.services.use}.
 * </ul>
 *
 * <p>Cloud Storage accepts a request without a user project when the caller has {@code
 * resourcemanager.projects.createBillingAssignment} on the project of the bucket. The Cloud Storage
 * client also sends the quota project of the credentials when no user project is set. Run these
 * tests with a caller and with credentials for which neither applies. Otherwise the HTTP cases
 * pass even when the library does not send the user project.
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

  private static final Logger LOG = LoggerFactory.getLogger(GcsRequesterPaysIntegrationTest.class);

  private Storage storage;
  private String bucketName;
  private String userProject;
  private String directory;
  private GcsItemId itemId;

  @BeforeEach
  void setUp() {
    bucketName = System.getProperty(REQUESTER_PAYS_BUCKET_PROPERTY);
    userProject = System.getProperty(USER_PROJECT_PROPERTY);
    storage = StorageOptions.getDefaultInstance().getService();
    directory = "requester-pays-it-" + UUID.randomUUID();
    String objectName = directory + "/file.txt";
    itemId = GcsItemId.builder().setBucketName(bucketName).setObjectName(objectName).build();
    storage.create(
        BlobInfo.newBuilder(BlobId.of(bucketName, objectName)).build(),
        TEST_FILE_CONTENT,
        Storage.BlobTargetOption.userProject(userProject));
  }

  @AfterEach
  void tearDown() {
    if (storage == null) {
      return;
    }
    try {
      storage.delete(
          BlobId.of(bucketName, itemId.getObjectName().get()),
          Storage.BlobSourceOption.userProject(userProject));
    } catch (Exception e) {
      LOG.warn("Failed to delete object {} during cleanup", itemId, e);
    }
    try {
      storage.close();
    } catch (Exception e) {
      LOG.warn("Failed to close storage during cleanup", e);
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

    try (GcsFileSystemImpl fileSystem = createFileSystem(protocol)) {
      GcsListPage<GcsItemInfo> page =
          fileSystem.getGcsClient().listObjectsPage(directoryId, GcsListOptions.LIST_DIRECTORY);

      assertThat(listedNames(page)).containsExactly(itemId.getObjectName().get());
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = GcsClientOptions.Protocol.class,
      names = {"HTTP", "BIDI"})
  void getGcsItemInfo_requesterPaysBucket_returnsObjectSize(GcsClientOptions.Protocol protocol)
      throws IOException {
    try (GcsFileSystemImpl fileSystem = createFileSystem(protocol)) {
      GcsItemInfo itemInfo = fileSystem.getGcsClient().getGcsItemInfo(itemId);

      assertThat(itemInfo.getSize()).isEqualTo((long) TEST_FILE_CONTENT.length);
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = GcsClientOptions.Protocol.class,
      names = {"HTTP", "BIDI"})
  void open_requesterPaysBucketWithUnknownSize_readsSizeAndContent(
      GcsClientOptions.Protocol protocol) throws IOException {
    ByteBuffer buffer = ByteBuffer.allocate(TEST_FILE_CONTENT.length);

    try (GcsFileSystemImpl fileSystem = createFileSystem(protocol);
        VectoredSeekableByteChannel channel =
            fileSystem.open(itemId, GcsReadOptions.builder().build())) {
      long size = channel.size();
      int bytesRead = 0;
      while (buffer.hasRemaining() && bytesRead >= 0) {
        bytesRead = channel.read(buffer);
      }

      assertThat(size).isEqualTo((long) TEST_FILE_CONTENT.length);
      assertThat(buffer.array()).isEqualTo(TEST_FILE_CONTENT);
    }
  }

  private GcsFileSystemImpl createFileSystem(GcsClientOptions.Protocol protocol) {
    GcsClientOptions clientOptions =
        GcsClientOptions.builder().setProtocol(protocol).setUserProject(userProject).build();
    return new GcsFileSystemImpl(
        GcsFileSystemOptions.builder().setGcsClientOptions(clientOptions).build());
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
