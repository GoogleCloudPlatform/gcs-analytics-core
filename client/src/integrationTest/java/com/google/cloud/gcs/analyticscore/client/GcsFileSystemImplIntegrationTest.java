/*
 * Copyright 2025 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.google.cloud.gcs.analyticscore.client;

import com.google.api.gax.rpc.FailedPreconditionException;
import com.google.api.gax.rpc.NotFoundException;
import com.google.cloud.NoCredentials;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.google.common.base.CharMatcher;
import com.google.common.collect.ImmutableMap;
import com.google.storage.control.v2.DeleteFolderRequest;
import com.google.storage.control.v2.Folder;
import com.google.storage.control.v2.GetFolderRequest;
import com.google.storage.control.v2.ListFoldersRequest;
import com.google.storage.control.v2.StorageControlClient;
import java.io.FileNotFoundException;
import java.nio.channels.WritableByteChannel;
import java.nio.file.AccessDeniedException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

// TODO: Setup buckets and test data as part of setup on place of relying on existing bucket.
class GcsFileSystemImplIntegrationTest {

    private static final String GCS_INTEGRATION_TEST_BUCKET_PROPERTY = "gcs.integration.test.bucket";
    private static final String GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY =
            "gcs.integration.test.hns.bucket";
    private static final String PUBLIC_BUCKET_NAME = "cloud-samples-data";
    private static final String PUBLIC_PARQUET_OBJECT = "bigquery/us-states/us-states.parquet";
    private static final String PUBLIC_CSV_OBJECT = "bigquery/us-states/us-states.csv";
    private static final String PUBLIC_PARQUET_URI_STRING =
            "gs://" + PUBLIC_BUCKET_NAME + "/" + PUBLIC_PARQUET_OBJECT;
    private static final String PUBLIC_CSV_URI_STRING =
            "gs://" + PUBLIC_BUCKET_NAME + "/" + PUBLIC_CSV_OBJECT;
    private static final String PRIVATE_BUCKET_NAME =
            "gcs-connector-private-test-bucket-do-not-delete";
    private static final String PRIVATE_PARQUET_OBJECT = "tpch_customer_1.parquet";
    private static final String PRIVATE_PARQUET_URI_STRING =
            "gs://" + PRIVATE_BUCKET_NAME + "/" + PRIVATE_PARQUET_OBJECT;
    private static final byte[] TEST_FILE_CONTENT =
            "test file content".getBytes(StandardCharsets.UTF_8);

    private static final Logger LOG = LoggerFactory.getLogger(GcsFileSystemImplIntegrationTest.class);

    private Storage storage;
    private List<BlobId> blobsToDelete;
    private List<String> bucketsToDelete;
    private List<String> foldersToDelete;
    private GcsFileSystemImpl gcsFileSystem;

    @BeforeEach
    void setUp() {
        storage = StorageOptions.getDefaultInstance().getService();
        blobsToDelete = new ArrayList<>();
        bucketsToDelete = new ArrayList<>();
        foldersToDelete = new ArrayList<>();
        gcsFileSystem = createFileSystem(GcsClientOptions.builder().build());
    }

    @AfterEach
    void tearDown() {
        try {
            if (gcsFileSystem != null) {
                try {
                    gcsFileSystem.close();
                } catch (Exception e) {
                    LOG.warn("Failed to close gcsFileSystem during cleanup", e);
                }
            }
            if (storage != null) {
                for (BlobId blobId : blobsToDelete) {
                    try {
                        storage.delete(blobId);
                    } catch (Exception e) {
                        LOG.warn("Failed to delete blob {} during cleanup", blobId, e);
                    }
                }
            }
            if (!foldersToDelete.isEmpty()) {
                deleteFoldersDeepestFirst(foldersToDelete);
            }
            if (storage != null) {
                for (String bucketName : bucketsToDelete) {
                    cleanupEphemeralBucket(bucketName);
                }
            }
        } finally {
            blobsToDelete.clear();
            foldersToDelete.clear();
            bucketsToDelete.clear();
        }
    }

    @Test
    void open_publicObject_canReadContent() throws IOException {
        String gcsObject = PUBLIC_CSV_URI_STRING;
        GcsFileInfo fileInfo = gcsFileSystem.getFileInfoObject(URI.create(gcsObject));
        GcsReadOptions readOptions = GcsReadOptions.builder().build();

        try (VectoredSeekableByteChannel channel = gcsFileSystem.open(fileInfo, readOptions)) {
            assertThat(channel.isOpen()).isTrue();
            assertThat(channel.size()).isGreaterThan(0L);

            ByteBuffer buffer = ByteBuffer.allocate(10);
            int bytesRead = channel.read(buffer);

            assertThat(bytesRead).isEqualTo(10);
            // The first line of us-states.csv is "name,post_abbr"
            assertThat(new String(buffer.array(), StandardCharsets.UTF_8)).isEqualTo("name,post_");
        }
    }

    @Test
    void getFileInfo_noCredentialProvided_urlPointsToPublicObject_success() throws IOException {
        String gcsObject = PUBLIC_PARQUET_URI_STRING;

        GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(URI.create(gcsObject));

        assertThat(fileInfo.getItemInfo().getItemId().isGcsObject()).isTrue();
        assertThat(fileInfo.getItemInfo().getItemId().getObjectName()).hasValue(PUBLIC_PARQUET_OBJECT);
        assertThat(fileInfo.getItemInfo().getItemId().getBucketName()).isEqualTo(PUBLIC_BUCKET_NAME);
        assertThat(fileInfo.getItemInfo().getSize()).isGreaterThan(0L);
        assertThat(fileInfo.getItemInfo().getContentGeneration().isPresent()).isTrue();
        assertThat(fileInfo.getItemInfo().getCreationTime()).isGreaterThan(0L);
        assertThat(fileInfo.getItemInfo().getModificationTime()).isGreaterThan(0L);
        assertThat(fileInfo.getItemInfo().getItemType()).isEqualTo(GcsItemInfo.ItemType.OBJECT);
    }

    @Test
    void getFileInfo_noCredentialProvided_urlPointsToPrivateObject_usesApplicationDefaultCredentials()
            throws IOException {
        String object = PRIVATE_PARQUET_URI_STRING;

        GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(URI.create(object));

        assertThat(fileInfo.getItemInfo().getItemId().isGcsObject()).isTrue();
        assertThat(fileInfo.getItemInfo().getItemId().getObjectName()).hasValue(PRIVATE_PARQUET_OBJECT);
        assertThat(fileInfo.getItemInfo().getItemId().getBucketName()).isEqualTo(PRIVATE_BUCKET_NAME);
    }

    @Test
    void getFileInfo_anonymousCredentialProvided_urlPointsToPublicObject_success()
            throws IOException {
        String gcsObject = PUBLIC_PARQUET_URI_STRING;
        GcsFileSystemOptions options =
                GcsFileSystemOptions.builder()
                        .setGcsClientOptions(GcsClientOptions.builder().build())
                        .build();

        try (GcsFileSystemImpl anonFileSystem =
                new GcsFileSystemImpl(NoCredentials.getInstance(), options)) {
            GcsFileInfo fileInfo = anonFileSystem.getFileInfo(URI.create(gcsObject));

            assertThat(fileInfo.getItemInfo().getItemId().isGcsObject()).isTrue();
            assertThat(fileInfo.getItemInfo().getItemId().getObjectName())
                    .hasValue(PUBLIC_PARQUET_OBJECT);
            assertThat(fileInfo.getItemInfo().getItemId().getBucketName()).isEqualTo(PUBLIC_BUCKET_NAME);
        }
    }

    @Test
    void getFileInfo_anonymousCredentialProvided_urlPointsToPrivateObject_throws() {
        String object = PRIVATE_PARQUET_URI_STRING;
        GcsFileSystemOptions options =
                GcsFileSystemOptions.builder()
                        .setGcsClientOptions(GcsClientOptions.builder().build())
                        .build();

        try (GcsFileSystemImpl anonFileSystem =
                new GcsFileSystemImpl(NoCredentials.getInstance(), options)) {
            AccessDeniedException exception =
                    assertThrows(
                            AccessDeniedException.class, () -> anonFileSystem.getFileInfo(URI.create(object)));

            assertThat(exception).hasMessageThat().contains("Access denied to object during metadata lookup");
        }
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void getFileInfo_flatBucket_returnsBucketInfo() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        URI bucketUri = URI.create("gs://" + bucketName);

        GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(bucketUri);

        assertThat(fileInfo.getItemInfo().getItemType()).isEqualTo(GcsItemInfo.ItemType.BUCKET);
        assertThat(fileInfo.getItemInfo().getItemId().getBucketName()).isEqualTo(bucketName);
        assertThat(fileInfo.getItemInfo().getItemId().getObjectName()).isEmpty();
        assertThat(fileInfo.getItemInfo().getSize()).isEqualTo(0L);
        assertThat(fileInfo.getUri()).isEqualTo(URI.create("gs://" + bucketName + "/"));
    }

    @Test
    void getFileInfo_nonExistentBucket_throwsFileNotFoundException() {
        URI nonExistentBucketUri = URI.create("gs://non-existent-bucket-" + UUID.randomUUID());
        assertThrows(
                FileNotFoundException.class, () -> gcsFileSystem.getFileInfo(nonExistentBucketUri));
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void getFileInfo_flatFile_returnsObjectInfoWithAttributes() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        TestWriteContext ctx = new TestWriteContext(bucketName, blobsToDelete);
        byte[] ownerValue = "alice".getBytes(StandardCharsets.UTF_8);
        storage.create(
                BlobInfo.newBuilder(BlobId.of(bucketName, ctx.objectName))
                        .setMetadata(GcsItemInfo.encodeMetadata(ImmutableMap.of("owner", ownerValue)))
                        .build(),
                TEST_FILE_CONTENT);

        GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(ctx.uri);

        assertThat(fileInfo.getItemInfo().getItemType()).isEqualTo(GcsItemInfo.ItemType.OBJECT);
        assertThat(fileInfo.getItemInfo().getSize()).isEqualTo((long) TEST_FILE_CONTENT.length);
        assertThat(fileInfo.getItemInfo().getItemId().getObjectName()).hasValue(ctx.objectName);
        assertThat(fileInfo.getUri()).isEqualTo(ctx.uri);
        assertThat(fileInfo.getAttributes().get("owner")).isEqualTo(ownerValue);
    }

    @ParameterizedTest
    @CsvSource({"a b.txt,a%20b.txt,1", "a%20b.txt,a%2520b.txt,2", "a#b?c.txt,a%23b%3Fc.txt,3"})
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void getFileInfo_objectNameNeedingPercentEncoding_returnsUriThatResolvesToThatObject(
            String fileName, String encodedFileName, long size) throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        String folder = "test-folder-" + UUID.randomUUID() + "/";
        // "a b.txt" and "a%20b.txt" are two objects: only percent-encoding tells their URIs apart.
        // Each object has its own size, which shows which object a lookup found.
        List<String> fileNames = List.of("a b.txt", "a%20b.txt", "a#b?c.txt");
        for (int i = 0; i < fileNames.size(); i++) {
            BlobId blobId = BlobId.of(bucketName, folder + fileNames.get(i));
            blobsToDelete.add(blobId);
            storage.create(BlobInfo.newBuilder(blobId).build(), new byte[i + 1]);
        }
        GcsItemId itemId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(folder + fileName).build();

        URI uri = gcsFileSystem.getFileInfo(itemId).getUri();
        GcsItemInfo infoByUri = gcsFileSystem.getFileInfo(uri).getItemInfo();
        GcsItemInfo objectInfoByUri = gcsFileSystem.getFileInfoObject(uri).getItemInfo();

        assertThat(uri.toString()).isEqualTo("gs://" + bucketName + "/" + folder + encodedFileName);
        assertThat(uri.getPath()).isEqualTo("/" + folder + fileName);
        assertThat(infoByUri.getItemId().getObjectName()).hasValue(folder + fileName);
        assertThat(infoByUri.getSize()).isEqualTo(size);
        assertThat(objectInfoByUri.getItemId().getObjectName()).hasValue(folder + fileName);
        assertThat(objectInfoByUri.getSize()).isEqualTo(size);
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void getFileInfo_flatNonExistentObject_throwsFileNotFoundException() {
        String bucketName = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        URI nonExistentUri =
                URI.create("gs://" + bucketName + "/non-existent-file-" + UUID.randomUUID() + ".parquet");
        assertThrows(FileNotFoundException.class, () -> gcsFileSystem.getFileInfo(nonExistentUri));
    }

    @ParameterizedTest(name = "trailingSlash={0}")
    @ValueSource(booleans = {true, false})
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void getFileInfo_flatImplicitDirectory_returnsInferredDirectory(boolean trailingSlash)
            throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        TestWriteContext ctx = new TestWriteContext(bucketName, blobsToDelete);
        writeObject(ctx.itemId, TEST_FILE_CONTENT);
        URI dirUri = URI.create("gs://" + bucketName + "/" + ctx.folderName + "/");

        GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(toInputUri(dirUri, trailingSlash));

        assertThat(fileInfo.getItemInfo().getItemType())
                .isEqualTo(GcsItemInfo.ItemType.INFERRED_DIRECTORY);
        assertThat(fileInfo.getItemInfo().getSize()).isEqualTo(0L);
        assertThat(fileInfo.getItemInfo().getItemId().getObjectName()).hasValue(ctx.folderName + "/");
        assertThat(fileInfo.getItemInfo().getContentGeneration()).isEmpty();
        assertThat(fileInfo.getUri()).isEqualTo(dirUri);
    }

    @ParameterizedTest(name = "trailingSlash={0}")
    @ValueSource(booleans = {true, false})
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void getFileInfo_flatPlaceholderDirectory_returnsPlaceholderDirectory(boolean trailingSlash)
            throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        String folderName = "test-folder-" + UUID.randomUUID();
        createPlaceholderDirectory(bucketName, folderName);
        URI dirUri = URI.create("gs://" + bucketName + "/" + folderName + "/");

        GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(toInputUri(dirUri, trailingSlash));

        assertThat(fileInfo.getItemInfo().getItemType())
                .isEqualTo(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY);
        assertThat(fileInfo.getItemInfo().getSize()).isEqualTo(0L);
        assertThat(fileInfo.getItemInfo().getItemId().getObjectName()).hasValue(folderName + "/");
        assertThat(fileInfo.getItemInfo().getContentGeneration()).isPresent();
        assertThat(fileInfo.getUri()).isEqualTo(dirUri);
    }

    @ParameterizedTest(name = "trailingSlash={0}")
    @ValueSource(booleans = {true, false})
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void getFileInfo_flatNonExistentDirectory_throwsFileNotFoundException(boolean trailingSlash) {
        String bucketName = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        URI dirUri =
                URI.create("gs://" + bucketName + "/non-existent-folder-" + UUID.randomUUID() + "/");
        URI inputUri = toInputUri(dirUri, trailingSlash);

        assertThrows(FileNotFoundException.class, () -> gcsFileSystem.getFileInfo(inputUri));
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void getFileInfo_hnsBucket_returnsBucketInfo() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        URI bucketUri = URI.create("gs://" + bucketName);

        GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(bucketUri);

        assertThat(fileInfo.getItemInfo().getItemType()).isEqualTo(GcsItemInfo.ItemType.BUCKET);
        assertThat(fileInfo.getItemInfo().getItemId().getBucketName()).isEqualTo(bucketName);
        assertThat(fileInfo.getItemInfo().getItemId().getObjectName()).isEmpty();
        assertThat(fileInfo.getItemInfo().getSize()).isEqualTo(0L);
        assertThat(fileInfo.getUri()).isEqualTo(URI.create("gs://" + bucketName + "/"));
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void getFileInfo_hnsFile_returnsObjectInfo() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        TestWriteContext ctx = new TestWriteContext(bucketName, blobsToDelete, foldersToDelete);
        writeObject(ctx.itemId, TEST_FILE_CONTENT);

        GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(ctx.uri);

        assertThat(fileInfo.getItemInfo().getItemType()).isEqualTo(GcsItemInfo.ItemType.OBJECT);
        assertThat(fileInfo.getItemInfo().getSize()).isEqualTo((long) TEST_FILE_CONTENT.length);
        assertThat(fileInfo.getItemInfo().getItemId().getObjectName()).hasValue(ctx.objectName);
        assertThat(fileInfo.getUri()).isEqualTo(ctx.uri);
    }

    @ParameterizedTest(name = "trailingSlash={0}")
    @ValueSource(booleans = {true, false})
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void getFileInfo_hnsFolder_returnsNativeFolder(boolean trailingSlash) throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        TestWriteContext ctx = new TestWriteContext(bucketName, blobsToDelete, foldersToDelete);
        writeObject(ctx.itemId, TEST_FILE_CONTENT);
        URI folderUri = URI.create("gs://" + bucketName + "/" + ctx.folderName + "/");

        GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(toInputUri(folderUri, trailingSlash));

        assertThat(fileInfo.getItemInfo().getItemType()).isEqualTo(GcsItemInfo.ItemType.NATIVE_FOLDER);
        assertThat(fileInfo.getItemInfo().getSize()).isEqualTo(0L);
        assertThat(fileInfo.getItemInfo().getItemId().getObjectName()).hasValue(ctx.folderName + "/");
        assertThat(fileInfo.getUri()).isEqualTo(folderUri);
    }

    @ParameterizedTest(name = "trailingSlash={0}")
    @ValueSource(booleans = {true, false})
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void getFileInfo_hnsNonExistentDirectory_throwsFileNotFoundException(boolean trailingSlash) {
        String bucketName = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        URI dirUri =
                URI.create("gs://" + bucketName + "/non-existent-folder-" + UUID.randomUUID() + "/");
        URI inputUri = toInputUri(dirUri, trailingSlash);

        assertThrows(FileNotFoundException.class, () -> gcsFileSystem.getFileInfo(inputUri));
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void create_object_canWriteContent() throws IOException {
        TestWriteContext ctx =
                new TestWriteContext(
                        System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY), blobsToDelete);
        GcsWriteOptions writeOptions = GcsWriteOptions.builder().build();
        byte[] content = "test content".getBytes(StandardCharsets.UTF_8);

        try (WritableByteChannel channel = gcsFileSystem.create(ctx.itemId, writeOptions)) {
            ByteBuffer buffer = ByteBuffer.wrap(content);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
        }

        GcsFileInfo fileInfo = gcsFileSystem.getFileInfoObject(ctx.uri);
        assertThat(fileInfo.getItemInfo().getSize()).isEqualTo((long) content.length);
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void create_overwriteDisabled_throwsFileAlreadyExistsException() throws IOException {
        TestWriteContext ctx =
                new TestWriteContext(
                        System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY), blobsToDelete);
        byte[] content = "test".getBytes(StandardCharsets.UTF_8);
        // We do a preliminary setup write
        GcsWriteOptions writeOptions = GcsWriteOptions.builder().build();
        try (WritableByteChannel channel = gcsFileSystem.create(ctx.itemId, writeOptions)) {
            ByteBuffer buffer = ByteBuffer.wrap(content);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
        }

        GcsWriteOptions noOverwriteOptions = GcsWriteOptions.builder()
                .setOverwriteExisting(false)
                .build();

        FileAlreadyExistsException exception =
                assertThrows(FileAlreadyExistsException.class, () -> {
                    try (WritableByteChannel channel = gcsFileSystem.create(ctx.itemId, noOverwriteOptions)) {
                        ByteBuffer buffer = ByteBuffer.wrap(content);
                        while (buffer.hasRemaining()) {
                            channel.write(buffer);
                        }
                    }
                });
        assertThat(exception.getFile()).isEqualTo(ctx.uri.toString());
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void create_withParallelCompositeUpload_success() throws IOException {
        TestWriteContext ctx =
                new TestWriteContext(
                        System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY), blobsToDelete);
        GcsClientOptions clientOptions =
                GcsClientOptions.builder()
                        .setUploadType(GcsClientOptions.UploadType.PARALLEL_COMPOSITE_UPLOAD)
                        .build();
        try (GcsFileSystemImpl pcuFileSystem = createFileSystem(clientOptions)) {
            GcsWriteOptions writeOptions = GcsWriteOptions.builder().build();
            byte[] content = "test content".getBytes(StandardCharsets.UTF_8);

            try (WritableByteChannel channel = pcuFileSystem.create(ctx.itemId, writeOptions)) {
                ByteBuffer buffer = ByteBuffer.wrap(content);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
            }

            GcsFileInfo fileInfo = pcuFileSystem.getFileInfoObject(ctx.uri);
            assertThat(fileInfo.getItemInfo().getSize()).isEqualTo((long) content.length);
        }
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void createEmptyObject_directoryMarker_isIdempotentOnSecondCall() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        String dirObjectName = "test-folder/test-dir-" + UUID.randomUUID() + "/";
        blobsToDelete.add(BlobId.of(bucketName, dirObjectName));
        GcsItemId dirItemId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(dirObjectName).build();
        GcsClient gcsClient = gcsFileSystem.getGcsClient();

        gcsClient.createEmptyObject(dirItemId);
        GcsItemInfo firstItemInfo = gcsClient.getGcsItemInfo(dirItemId);
        assertThat(firstItemInfo.getSize()).isEqualTo(0L);
        assertThat(firstItemInfo.getContentGeneration()).isPresent();

        // Second call hits HTTP 412 (ifGenerationMatch=0) and verifies the existing 0-byte marker.
        gcsClient.createEmptyObject(dirItemId);
        GcsItemInfo secondItemInfo = gcsClient.getGcsItemInfo(dirItemId);
        assertThat(secondItemInfo.getSize()).isEqualTo(0L);
        assertThat(secondItemInfo.getContentGeneration())
                .isEqualTo(firstItemInfo.getContentGeneration());
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void createEmptyObject_existingNonEmptyObjectWithOverwriteFalse_throwsFileAlreadyExistsException()
            throws IOException {
        TestWriteContext ctx =
                new TestWriteContext(
                        System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY), blobsToDelete);
        byte[] content = "existing-data".getBytes(StandardCharsets.UTF_8);
        writeObject(ctx.itemId, content);
        GcsClient gcsClient = gcsFileSystem.getGcsClient();

        FileAlreadyExistsException exception =
                assertThrows(
                        FileAlreadyExistsException.class,
                        () ->
                                gcsClient.createEmptyObject(
                                        ctx.itemId,
                                        GcsWriteOptions.builder()
                                                .setOverwriteExisting(false)
                                                .build()));

        assertThat(exception.getFile()).isEqualTo(ctx.uri.toString());
        assertThat(gcsClient.getGcsItemInfo(ctx.itemId).getSize())
                .isEqualTo((long) content.length);
    }

    @Test
    void create_nonExistentBucket_throwsFileNotFoundException() {
        TestWriteContext ctx =
                new TestWriteContext("non-existent-bucket-" + UUID.randomUUID(), blobsToDelete);
        GcsWriteOptions writeOptions = GcsWriteOptions.builder().build();
        byte[] content = "test".getBytes(StandardCharsets.UTF_8);

        assertThrows(FileNotFoundException.class, () -> {
            try (WritableByteChannel channel = gcsFileSystem.create(ctx.itemId, writeOptions)) {
                ByteBuffer buffer = ByteBuffer.wrap(content);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
            }
        });
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void mkdirs_createsDirectoryMarkerAndIsIdempotent_success() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        String parentDirName = "test-mkdirs-" + UUID.randomUUID() + "/";
        String dirObjectName = parentDirName + "subdir/";
        URI parentDirUri = URI.create("gs://" + bucketName + "/" + parentDirName);
        URI dirUri = URI.create("gs://" + bucketName + "/" + dirObjectName);
        blobsToDelete.add(BlobId.of(bucketName, dirObjectName));
        blobsToDelete.add(BlobId.of(bucketName, parentDirName));

        // Verify leaf-only directory marker creation (parent marker object is not created)
        gcsFileSystem.mkdirs(dirUri);
        GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(dirUri);
        assertThat(fileInfo.getItemInfo().getItemId().getObjectName()).hasValue(dirObjectName);
        assertThat(fileInfo.getItemInfo().getSize()).isEqualTo(0L);
        assertThat(storage.get(BlobId.of(bucketName, parentDirName))).isNull();
        assertThat(gcsFileSystem.getFileInfo(parentDirUri).getItemInfo().getItemType())
                .isEqualTo(GcsItemInfo.ItemType.INFERRED_DIRECTORY);

        // Verify calling mkdirs on an existing directory is idempotent
        assertDoesNotThrow(() -> gcsFileSystem.mkdirs(dirUri));
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void mkdirs_withConflictingFile_throwsFileAlreadyExistsException() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        TestWriteContext ctx = new TestWriteContext(bucketName, blobsToDelete);
        blobsToDelete.add(BlobId.of(bucketName, ctx.objectName + "/subdir/"));
        try (WritableByteChannel channel =
                gcsFileSystem.create(ctx.itemId, GcsWriteOptions.builder().build())) {
            channel.write(ByteBuffer.wrap("file content".getBytes(StandardCharsets.UTF_8)));
        }
        URI subdirUri = URI.create(ctx.uri.toString() + "/subdir");

        FileAlreadyExistsException exception =
                assertThrows(FileAlreadyExistsException.class, () -> gcsFileSystem.mkdirs(subdirUri));
        assertThat(exception.getFile()).isEqualTo(ctx.uri.toString() + "/subdir/");
        assertThat(exception.getOtherFile()).isEqualTo(ctx.uri.toString());
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void mkdirs_createsHnsFolderRecursivelyAndIsIdempotent_success() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        String rootFolder = "test-folder-" + UUID.randomUUID();
        String middleFolder = rootFolder + "/nested";
        String leafFolder = middleFolder + "/leaf";
        // Register parent-first so tearDown()'s deepest-first folder deletion is exercised.
        foldersToDelete.add("projects/_/buckets/" + bucketName + "/folders/" + rootFolder);
        foldersToDelete.add("projects/_/buckets/" + bucketName + "/folders/" + middleFolder);
        foldersToDelete.add("projects/_/buckets/" + bucketName + "/folders/" + leafFolder);
        URI leafUri = URI.create("gs://" + bucketName + "/" + leafFolder + "/");
        GcsFileSystemOptions options = GcsFileSystemOptions.builder()
                .setHnsApiEnabled(true)
                .build();
        try (GcsFileSystemImpl hnsFileSystem = new GcsFileSystemImpl(options)) {
            hnsFileSystem.mkdirs(leafUri);

            for (String folder : List.of(rootFolder, middleFolder, leafFolder)) {
                URI folderUri = URI.create("gs://" + bucketName + "/" + folder + "/");
                GcsItemInfo folderInfo =
                        hnsFileSystem.getGcsClient().getFolderInfo(UriUtil.getItemIdFromUri(folderUri));
                assertThat(folderInfo.getItemId().getObjectName()).hasValue(folder + "/");
                assertThat(folderInfo.getItemType()).isEqualTo(GcsItemInfo.ItemType.NATIVE_FOLDER);
            }

            // Verify calling mkdirs on an existing folder hierarchy is idempotent
            assertDoesNotThrow(() -> hnsFileSystem.mkdirs(leafUri));
        }
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void listFolders_hnsNestedFolders_returnsDirectoryFormNames() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        String rootFolder = "test-list-folders-" + UUID.randomUUID();
        String nestedFolder = rootFolder + "/nested";
        String leafFolder = nestedFolder + "/leaf";
        registerFolderForCleanup(bucketName, rootFolder);
        registerFolderForCleanup(bucketName, nestedFolder);
        registerFolderForCleanup(bucketName, leafFolder);
        GcsItemId rootId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(rootFolder).build();
        GcsItemId leafId =
                GcsItemId.builder()
                        .setBucketName(bucketName)
                        .setObjectName(leafFolder + "/")
                        .build();
        GcsItemId missingId =
                GcsItemId.builder()
                        .setBucketName(bucketName)
                        .setObjectName("test-list-folders-missing-" + UUID.randomUUID() + "/")
                        .build();
        try (GcsFileSystemImpl hnsFileSystem =
                createFileSystem(GcsFileSystemOptions.builder().setHnsApiEnabled(true))) {
            GcsClient gcsClient = hnsFileSystem.getGcsClient();
            gcsClient.createFolder(leafId, true);

            List<GcsItemInfo> listed = gcsClient.listFolders(rootId);

            assertThat(
                            listed.stream()
                                    .map(GcsItemInfo::getItemType)
                                    .collect(Collectors.toList()))
                    .containsExactly(
                            GcsItemInfo.ItemType.NATIVE_FOLDER,
                            GcsItemInfo.ItemType.NATIVE_FOLDER,
                            GcsItemInfo.ItemType.NATIVE_FOLDER);
            assertThat(
                            listed.stream()
                                    .map(info -> info.getItemId().getObjectName().orElse(""))
                                    .collect(Collectors.toList()))
                    .containsExactly(rootFolder + "/", nestedFolder + "/", leafFolder + "/");
            assertThat(gcsClient.listFolders(missingId)).isEmpty();
        }
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void mkdirs_hnsWithConflictingFile_throwsFileAlreadyExistsException() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        TestWriteContext ctx = new TestWriteContext(bucketName, blobsToDelete, foldersToDelete);
        foldersToDelete.add("projects/_/buckets/" + bucketName + "/folders/" + ctx.objectName);
        foldersToDelete.add(
                "projects/_/buckets/" + bucketName + "/folders/" + ctx.objectName + "/subdir");
        GcsFileSystemOptions options = GcsFileSystemOptions.builder()
                .setHnsApiEnabled(true)
                .build();
        try (GcsFileSystemImpl hnsFileSystem = new GcsFileSystemImpl(options)) {
            try (WritableByteChannel channel =
                    hnsFileSystem.create(ctx.itemId, GcsWriteOptions.builder().build())) {
                channel.write(ByteBuffer.wrap("file content".getBytes(StandardCharsets.UTF_8)));
            }
            URI subdirUri = URI.create(ctx.uri.toString() + "/subdir");

            FileAlreadyExistsException exception =
                    assertThrows(
                            FileAlreadyExistsException.class,
                            () -> hnsFileSystem.mkdirs(subdirUri));
            assertThat(exception.getFile()).isEqualTo(ctx.uri.toString() + "/subdir/");
            assertThat(exception.getOtherFile()).isEqualTo(ctx.uri.toString());
        }
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void deleteFolderRecursive_folderWithSubFoldersAndObjects_deletesEverythingBelowIt()
            throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        String foldersPrefix = "projects/_/buckets/" + bucketName + "/folders/";
        String rootFolder = "test-delete-folder-recursive-" + UUID.randomUUID() + "/";
        String treeFolder = rootFolder + "tree/";
        String subFolder = treeFolder + "sub/";
        BlobId topObject = BlobId.of(bucketName, treeFolder + "a.txt");
        BlobId subObject = BlobId.of(bucketName, subFolder + "b.txt");
        // Registered so that cleanup removes whatever a failed delete leaves behind.
        foldersToDelete.add(foldersPrefix + rootFolder);
        foldersToDelete.add(foldersPrefix + treeFolder);
        foldersToDelete.add(foldersPrefix + subFolder);
        blobsToDelete.add(topObject);
        blobsToDelete.add(subObject);
        GcsItemId rootFolderId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(rootFolder).build();
        GcsItemId treeFolderId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(treeFolder).build();
        GcsItemId subFolderId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(subFolder).build();
        GcsFileSystemOptions options = GcsFileSystemOptions.builder()
                .setHnsApiEnabled(true)
                .build();
        try (GcsFileSystemImpl hnsFileSystem = new GcsFileSystemImpl(options)) {
            GcsClient gcsClient = hnsFileSystem.getGcsClient();
            gcsClient.createFolder(subFolderId, true);
            storage.create(BlobInfo.newBuilder(topObject).build(), TEST_FILE_CONTENT);
            storage.create(BlobInfo.newBuilder(subObject).build(), TEST_FILE_CONTENT);

            gcsClient.deleteFolderRecursive(treeFolderId);

            assertThrows(FileNotFoundException.class, () -> gcsClient.getFolderInfo(treeFolderId));
            assertThrows(FileNotFoundException.class, () -> gcsClient.getFolderInfo(subFolderId));
            assertThat(storage.get(topObject)).isNull();
            assertThat(storage.get(subObject)).isNull();
            // The parent of the deleted folder is still there.
            assertThat(gcsClient.getFolderInfo(rootFolderId).getItemId()).isEqualTo(rootFolderId);
        }
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void deleteFolderRecursive_folderNameWithLeadingSpace_deletesOnlyThatFolder()
            throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        String foldersPrefix = "projects/_/buckets/" + bucketName + "/folders/";
        String rootFolder = "test-delete-folder-recursive-" + UUID.randomUUID();
        String spaceFolder = rootFolder + "/ dir/";
        String plainFolder = rootFolder + "/dir/";
        BlobId spaceObject = BlobId.of(bucketName, spaceFolder + "in-space.txt");
        BlobId plainObject = BlobId.of(bucketName, plainFolder + "in-plain.txt");
        foldersToDelete.add(foldersPrefix + rootFolder);
        foldersToDelete.add(foldersPrefix + spaceFolder);
        foldersToDelete.add(foldersPrefix + plainFolder);
        blobsToDelete.add(spaceObject);
        blobsToDelete.add(plainObject);
        GcsItemId spaceFolderId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(spaceFolder).build();
        GcsItemId plainFolderId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(plainFolder).build();
        GcsFileSystemOptions options = GcsFileSystemOptions.builder()
                .setHnsApiEnabled(true)
                .build();
        try (GcsFileSystemImpl hnsFileSystem = new GcsFileSystemImpl(options)) {
            GcsClient gcsClient = hnsFileSystem.getGcsClient();
            gcsClient.createFolder(spaceFolderId, true);
            gcsClient.createFolder(plainFolderId, true);
            storage.create(BlobInfo.newBuilder(spaceObject).build(), TEST_FILE_CONTENT);
            storage.create(BlobInfo.newBuilder(plainObject).build(), TEST_FILE_CONTENT);

            gcsClient.deleteFolderRecursive(spaceFolderId);

            try (StorageControlClient controlClient = StorageControlClient.create()) {
                assertThrows(
                        NotFoundException.class,
                        () -> controlClient.getFolder(
                                GetFolderRequest.newBuilder()
                                        .setName(foldersPrefix + spaceFolder)
                                        .build()));
                assertThat(
                                controlClient
                                        .getFolder(
                                                GetFolderRequest.newBuilder()
                                                        .setName(foldersPrefix + plainFolder)
                                                        .build())
                                        .getName())
                        .isEqualTo(foldersPrefix + plainFolder);
            }
            assertThat(storage.get(spaceObject)).isNull();
            assertThat(storage.get(plainObject)).isNotNull();
        }
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void deleteFolder_nonEmptyThrowsDirectoryNotEmptyAndMissingIsNoOp() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        String rootFolder = "test-delete-folder-nonempty-" + UUID.randomUUID() + "/";
        String childFolder = rootFolder + "child/";
        registerFolderForCleanup(bucketName, rootFolder);
        registerFolderForCleanup(bucketName, childFolder);
        GcsItemId rootId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(rootFolder).build();
        GcsItemId childId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(childFolder).build();
        try (GcsFileSystemImpl hnsFileSystem =
                createFileSystem(GcsFileSystemOptions.builder().setHnsApiEnabled(true))) {
            GcsClient gcsClient = hnsFileSystem.getGcsClient();
            gcsClient.createFolder(childId, true);

            DirectoryNotEmptyException exception =
                    assertThrows(
                            DirectoryNotEmptyException.class, () -> gcsClient.deleteFolder(rootId));
            assertThat(exception).hasCauseThat().isInstanceOf(FailedPreconditionException.class);

            gcsClient.deleteFolder(childId);
            gcsClient.deleteFolder(rootId);
            assertThrows(FileNotFoundException.class, () -> gcsClient.getFolderInfo(rootId));
            // Deleting a missing folder is a no-op.
            assertDoesNotThrow(() -> gcsClient.deleteFolder(rootId));
        }
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void deleteFolderRecursive_missingFolder_returnsNormally() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        GcsItemId missingFolderId =
                GcsItemId.builder()
                        .setBucketName(bucketName)
                        .setObjectName("test-delete-folder-recursive-" + UUID.randomUUID() + "/")
                        .build();
        GcsFileSystemOptions options = GcsFileSystemOptions.builder()
                .setHnsApiEnabled(true)
                .build();
        try (GcsFileSystemImpl hnsFileSystem = new GcsFileSystemImpl(options)) {
            GcsClient gcsClient = hnsFileSystem.getGcsClient();

            assertDoesNotThrow(() -> gcsClient.deleteFolderRecursive(missingFolderId));
        }
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void deleteFolderRecursive_implicitFolderCreatedByObjectWrite_deletesFolderAndObjects()
            throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        String foldersPrefix = "projects/_/buckets/" + bucketName + "/folders/";
        String rootFolder = "test-delete-folder-recursive-" + UUID.randomUUID() + "/";
        String implicitFolder = rootFolder + "implicit/";
        String subFolder = implicitFolder + "sub/";
        BlobId nestedObject = BlobId.of(bucketName, subFolder + "file.txt");
        foldersToDelete.add(foldersPrefix + rootFolder);
        foldersToDelete.add(foldersPrefix + implicitFolder);
        foldersToDelete.add(foldersPrefix + subFolder);
        blobsToDelete.add(nestedObject);
        GcsItemId rootFolderId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(rootFolder).build();
        GcsItemId implicitFolderId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(implicitFolder).build();
        // Writing an object without createFolder creates implicit parent folders on HNS.
        storage.create(BlobInfo.newBuilder(nestedObject).build(), TEST_FILE_CONTENT);
        GcsFileSystemOptions options = GcsFileSystemOptions.builder()
                .setHnsApiEnabled(true)
                .build();
        try (GcsFileSystemImpl hnsFileSystem = new GcsFileSystemImpl(options)) {
            GcsClient gcsClient = hnsFileSystem.getGcsClient();

            gcsClient.deleteFolderRecursive(implicitFolderId);

            assertThrows(FileNotFoundException.class, () -> gcsClient.getFolderInfo(implicitFolderId));
            assertThat(storage.get(nestedObject)).isNull();
            assertThat(gcsClient.getFolderInfo(rootFolderId).getItemId()).isEqualTo(rootFolderId);
        }
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void deleteFolderRecursive_flatBucket_throwsIOExceptionWithFailedPreconditionCause() {
        String bucketName = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        String prefix = "test-delete-folder-recursive-" + UUID.randomUUID() + "/";
        BlobId childObject = BlobId.of(bucketName, prefix + "file.txt");
        blobsToDelete.add(childObject);
        storage.create(BlobInfo.newBuilder(childObject).build(), TEST_FILE_CONTENT);
        GcsItemId folderId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(prefix).build();

        IOException e =
                assertThrows(
                        IOException.class,
                        () -> gcsFileSystem.getGcsClient().deleteFolderRecursive(folderId));

        assertThat(e.getClass()).isEqualTo(IOException.class);
        assertThat(e).hasCauseThat().isInstanceOf(FailedPreconditionException.class);
        assertThat(e).hasMessageThat().contains("gs://" + bucketName + "/" + prefix);
        assertThat(storage.get(childObject)).isNotNull();
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void deleteFolder_folderNameWithLeadingSpace_deletesOnlyThatFolder() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        String rootFolder = "test-delete-folder-" + UUID.randomUUID();
        String spaceFolder = rootFolder + "/ dir/";
        String plainFolder = rootFolder + "/dir/";
        foldersToDelete.add("projects/_/buckets/" + bucketName + "/folders/" + rootFolder);
        foldersToDelete.add("projects/_/buckets/" + bucketName + "/folders/" + spaceFolder);
        foldersToDelete.add("projects/_/buckets/" + bucketName + "/folders/" + plainFolder);
        GcsItemId spaceFolderId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(spaceFolder).build();
        GcsItemId plainFolderId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(plainFolder).build();
        GcsFileSystemOptions options = GcsFileSystemOptions.builder()
                .setHnsApiEnabled(true)
                .build();
        try (GcsFileSystemImpl hnsFileSystem = new GcsFileSystemImpl(options)) {
            GcsClient gcsClient = hnsFileSystem.getGcsClient();
            gcsClient.createFolder(spaceFolderId, true);
            gcsClient.createFolder(plainFolderId, true);

            gcsClient.deleteFolder(spaceFolderId);

            try (StorageControlClient controlClient = StorageControlClient.create()) {
                String foldersPrefix = "projects/_/buckets/" + bucketName + "/folders/";
                assertThrows(
                        NotFoundException.class,
                        () -> controlClient.getFolder(
                                GetFolderRequest.newBuilder()
                                        .setName(foldersPrefix + spaceFolder)
                                        .build()));
                assertThat(
                                controlClient
                                        .getFolder(
                                                GetFolderRequest.newBuilder()
                                                        .setName(foldersPrefix + plainFolder)
                                                        .build())
                                        .getName())
                        .isEqualTo(foldersPrefix + plainFolder);
            }
        }
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void getFolderInfo_folderNameWithLeadingSpace_returnsThatFolder() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        String rootFolder = "test-get-folder-info-" + UUID.randomUUID();
        String spaceFolder = rootFolder + "/ dir/";
        foldersToDelete.add("projects/_/buckets/" + bucketName + "/folders/" + rootFolder);
        foldersToDelete.add("projects/_/buckets/" + bucketName + "/folders/" + spaceFolder);
        GcsItemId spaceFolderId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(spaceFolder).build();
        GcsFileSystemOptions options = GcsFileSystemOptions.builder()
                .setHnsApiEnabled(true)
                .build();
        try (GcsFileSystemImpl hnsFileSystem = new GcsFileSystemImpl(options)) {
            GcsClient gcsClient = hnsFileSystem.getGcsClient();
            gcsClient.createFolder(spaceFolderId, true);

            GcsItemInfo folderInfo = gcsClient.getFolderInfo(spaceFolderId);

            assertThat(folderInfo.getItemId()).isEqualTo(spaceFolderId);
            assertThat(folderInfo.getItemType()).isEqualTo(GcsItemInfo.ItemType.NATIVE_FOLDER);
        }
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void getFolderInfo_missingFolderWhoseNameIsCloseToExistingFolder_throwsFileNotFoundException()
            throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        String rootFolder = "test-get-folder-info-" + UUID.randomUUID();
        String plainFolder = rootFolder + "/dir/";
        foldersToDelete.add("projects/_/buckets/" + bucketName + "/folders/" + rootFolder);
        foldersToDelete.add("projects/_/buckets/" + bucketName + "/folders/" + plainFolder);
        GcsItemId plainFolderId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(plainFolder).build();
        // Neither of these two folders exists. Trimming the space of the first name, or cutting
        // one more trailing slash off the second, would name the existing folder "dir/".
        GcsItemId spaceFolderId =
                GcsItemId.builder()
                        .setBucketName(bucketName)
                        .setObjectName(rootFolder + "/ dir/")
                        .build();
        GcsItemId doubleSlashFolderId =
                GcsItemId.builder()
                        .setBucketName(bucketName)
                        .setObjectName(rootFolder + "/dir//")
                        .build();
        GcsFileSystemOptions options = GcsFileSystemOptions.builder()
                .setHnsApiEnabled(true)
                .build();
        try (GcsFileSystemImpl hnsFileSystem = new GcsFileSystemImpl(options)) {
            GcsClient gcsClient = hnsFileSystem.getGcsClient();
            gcsClient.createFolder(plainFolderId, true);

            assertThrows(FileNotFoundException.class, () -> gcsClient.getFolderInfo(spaceFolderId));
            assertThrows(
                    FileNotFoundException.class, () -> gcsClient.getFolderInfo(doubleSlashFolderId));
        }
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void renameFolder_folderNameWithLeadingSpace_renamesOnlyThatFolder() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        String foldersPrefix = "projects/_/buckets/" + bucketName + "/folders/";
        String rootFolder = "test-rename-folder-" + UUID.randomUUID();
        String spaceFolder = rootFolder + "/ dir/";
        String plainFolder = rootFolder + "/dir/";
        String renamedFolder = rootFolder + "/renamed/";
        BlobId spaceChild = BlobId.of(bucketName, spaceFolder + "child.txt");
        BlobId renamedChild = BlobId.of(bucketName, renamedFolder + "child.txt");
        BlobId plainChild = BlobId.of(bucketName, plainFolder + "child.txt");
        byte[] plainContent = "plain folder content".getBytes(StandardCharsets.UTF_8);
        // The renamed folder and its child object are registered under both names, so that cleanup
        // removes them whether or not the rename happened.
        blobsToDelete.add(spaceChild);
        blobsToDelete.add(renamedChild);
        blobsToDelete.add(plainChild);
        foldersToDelete.add(foldersPrefix + rootFolder);
        foldersToDelete.add(foldersPrefix + spaceFolder);
        foldersToDelete.add(foldersPrefix + plainFolder);
        foldersToDelete.add(foldersPrefix + renamedFolder);
        GcsItemId spaceFolderId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(spaceFolder).build();
        GcsItemId plainFolderId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(plainFolder).build();
        GcsItemId renamedFolderId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(renamedFolder).build();
        GcsFileSystemOptions options = GcsFileSystemOptions.builder()
                .setHnsApiEnabled(true)
                .build();
        try (GcsFileSystemImpl hnsFileSystem = new GcsFileSystemImpl(options)) {
            GcsClient gcsClient = hnsFileSystem.getGcsClient();
            gcsClient.createFolder(spaceFolderId, true);
            gcsClient.createFolder(plainFolderId, true);
            storage.create(BlobInfo.newBuilder(spaceChild).build(), TEST_FILE_CONTENT);
            storage.create(BlobInfo.newBuilder(plainChild).build(), plainContent);

            gcsClient.renameFolder(spaceFolderId, renamedFolderId);

            assertThat(storage.get(spaceChild)).isNull();
            assertThat(storage.readAllBytes(renamedChild)).isEqualTo(TEST_FILE_CONTENT);
            assertThat(storage.readAllBytes(plainChild)).isEqualTo(plainContent);
            try (StorageControlClient controlClient = StorageControlClient.create()) {
                assertThrows(
                        NotFoundException.class,
                        () -> controlClient.getFolder(
                                GetFolderRequest.newBuilder()
                                        .setName(foldersPrefix + spaceFolder)
                                        .build()));
                for (String folder : List.of(plainFolder, renamedFolder)) {
                    assertThat(
                                    controlClient
                                            .getFolder(
                                                    GetFolderRequest.newBuilder()
                                                            .setName(foldersPrefix + folder)
                                                            .build())
                                            .getName())
                            .isEqualTo(foldersPrefix + folder);
                }
            }
        }
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void renameFolder_destinationExists_throwsFileAlreadyExistsException() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        String foldersPrefix = "projects/_/buckets/" + bucketName + "/folders/";
        String rootFolder = "test-rename-folder-" + UUID.randomUUID();
        String srcFolder = rootFolder + "/src/";
        String dstFolder = rootFolder + "/dst/";
        foldersToDelete.add(foldersPrefix + rootFolder);
        foldersToDelete.add(foldersPrefix + srcFolder);
        foldersToDelete.add(foldersPrefix + dstFolder);
        GcsItemId srcFolderId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(srcFolder).build();
        GcsItemId dstFolderId =
                GcsItemId.builder().setBucketName(bucketName).setObjectName(dstFolder).build();
        GcsFileSystemOptions options = GcsFileSystemOptions.builder()
                .setHnsApiEnabled(true)
                .build();
        try (GcsFileSystemImpl hnsFileSystem = new GcsFileSystemImpl(options)) {
            GcsClient gcsClient = hnsFileSystem.getGcsClient();
            gcsClient.createFolder(srcFolderId, true);
            gcsClient.createFolder(dstFolderId, true);

            FileAlreadyExistsException exception =
                    assertThrows(
                            FileAlreadyExistsException.class,
                            () -> gcsClient.renameFolder(srcFolderId, dstFolderId));

            assertThat(exception.getFile()).isEqualTo("gs://" + bucketName + "/" + dstFolder);
            // Both folders are still there.
            for (GcsItemId folderId : List.of(srcFolderId, dstFolderId)) {
                assertThat(gcsClient.getFolderInfo(folderId).getItemId()).isEqualTo(folderId);
            }
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "gcs.integration.test.project-id", matches = ".+")
    void mkdirs_newBucket_createsBucket_success() throws IOException {
        String bucketName = "test-mkdirs-bucket-" + UUID.randomUUID();
        URI bucketUri = URI.create("gs://" + bucketName);
        bucketsToDelete.add(bucketName);

        gcsFileSystem.mkdirs(bucketUri);

        GcsItemInfo bucketInfo =
                gcsFileSystem
                        .getGcsClient()
                        .getBucketInfo(GcsItemId.builder().setBucketName(bucketName).build());
        assertThat(bucketInfo.getItemId().getBucketName()).isEqualTo(bucketName);
        assertThat(bucketInfo.getItemType()).isEqualTo(GcsItemInfo.ItemType.BUCKET);
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void deleteObject_existingObject_deletesObject() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        TestWriteContext ctx = new TestWriteContext(bucketName, blobsToDelete);
        writeObject(ctx.itemId, TEST_FILE_CONTENT);
        GcsClient gcsClient = gcsFileSystem.getGcsClient();

        gcsClient.deleteObject(ctx.itemId);

        assertThat(storage.get(BlobId.of(bucketName, ctx.objectName))).isNull();
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void deleteObject_staleGeneration_throwsGenerationMismatchAndKeepsObject() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        TestWriteContext ctx = new TestWriteContext(bucketName, blobsToDelete);
        writeObject(ctx.itemId, TEST_FILE_CONTENT);
        GcsClient gcsClient = gcsFileSystem.getGcsClient();
        long generation = gcsClient.getGcsItemInfo(ctx.itemId).getContentGeneration().get();
        GcsItemId staleItemId =
                GcsItemId.builder()
                        .setBucketName(bucketName)
                        .setObjectName(ctx.objectName)
                        .setContentGeneration(generation + 1)
                        .build();

        IOException exception =
                assertThrows(IOException.class, () -> gcsClient.deleteObject(staleItemId));

        assertThat(exception).hasMessageThat().contains("Generation mismatch");
        assertThat(gcsClient.getGcsItemInfo(ctx.itemId).getContentGeneration()).hasValue(generation);
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void deleteObject_nonExistentObject_returnsNormally() {
        TestWriteContext ctx =
                new TestWriteContext(
                        System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY), blobsToDelete);
        GcsClient gcsClient = gcsFileSystem.getGcsClient();

        assertDoesNotThrow(() -> gcsClient.deleteObject(ctx.itemId));
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void deleteObject_nonExistentObjectWithGeneration_returnsNormally() {
        String bucketName = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        TestWriteContext ctx = new TestWriteContext(bucketName, blobsToDelete);
        GcsItemId itemIdWithGeneration =
                GcsItemId.builder()
                        .setBucketName(bucketName)
                        .setObjectName(ctx.objectName)
                        .setContentGeneration(1L)
                        .build();
        GcsClient gcsClient = gcsFileSystem.getGcsClient();

        assertDoesNotThrow(() -> gcsClient.deleteObject(itemIdWithGeneration));
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void deleteObject_objectAlreadyDeletedWithSameGeneration_returnsNormally() throws IOException {
        String bucketName = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        TestWriteContext ctx = new TestWriteContext(bucketName, blobsToDelete);
        writeObject(ctx.itemId, TEST_FILE_CONTENT);
        GcsClient gcsClient = gcsFileSystem.getGcsClient();
        long generation = gcsClient.getGcsItemInfo(ctx.itemId).getContentGeneration().get();
        GcsItemId itemIdWithGeneration =
                GcsItemId.builder()
                        .setBucketName(bucketName)
                        .setObjectName(ctx.objectName)
                        .setContentGeneration(generation)
                        .build();
        gcsClient.deleteObject(itemIdWithGeneration);

        assertDoesNotThrow(() -> gcsClient.deleteObject(itemIdWithGeneration));
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void deleteObjects_multiChunkHttpBatchWithMissingObject_deletesAllExisting()
            throws IOException {
        String bucket = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        String prefix = "it-delete-objects-http-" + UUID.randomUUID() + "/";
        List<GcsItemId> toDelete = new ArrayList<>();
        List<String> createdNames = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            String name = prefix + "obj-" + i + ".txt";
            createdNames.add(name);
            createBlobForCleanup(bucket, name, TEST_FILE_CONTENT);
            GcsItemId baseId = GcsItemId.builder().setBucketName(bucket).setObjectName(name).build();
            long gen = gcsFileSystem.getGcsClient().getGcsItemInfo(baseId).getContentGeneration().get();
            toDelete.add(
                    GcsItemId.builder()
                            .setBucketName(bucket)
                            .setObjectName(name)
                            .setContentGeneration(gen)
                            .build());
        }
        toDelete.add(
                GcsItemId.builder()
                        .setBucketName(bucket)
                        .setObjectName(prefix + "missing.txt")
                        .build());

        try (GcsFileSystemImpl fs =
                createFileSystem(GcsClientOptions.builder().setMaxRequestsPerBatch(2).build())) {
            fs.getGcsClient().deleteObjects(toDelete);
        }
        for (String name : createdNames) {
            assertThat(storage.get(BlobId.of(bucket, name))).isNull();
        }
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void deleteObjects_httpBatchWithStaleGeneration_throwsAndDeletesValidSiblings()
            throws IOException {
        String bucket = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        String prefix = "it-delete-objects-stale-" + UUID.randomUUID() + "/";
        String valid1 = prefix + "valid-1.txt";
        String stale = prefix + "stale.txt";
        String valid2 = prefix + "valid-2.txt";
        for (String name : List.of(valid1, stale, valid2)) {
            createBlobForCleanup(bucket, name, TEST_FILE_CONTENT);
        }
        GcsClient gcsClient = gcsFileSystem.getGcsClient();
        long gen1 =
                gcsClient
                        .getGcsItemInfo(
                                GcsItemId.builder().setBucketName(bucket).setObjectName(valid1).build())
                        .getContentGeneration()
                        .get();
        long staleGen =
                gcsClient
                        .getGcsItemInfo(
                                GcsItemId.builder().setBucketName(bucket).setObjectName(stale).build())
                        .getContentGeneration()
                        .get();
        long gen2 =
                gcsClient
                        .getGcsItemInfo(
                                GcsItemId.builder().setBucketName(bucket).setObjectName(valid2).build())
                        .getContentGeneration()
                        .get();
        List<GcsItemId> batch =
                List.of(
                        GcsItemId.builder()
                                .setBucketName(bucket)
                                .setObjectName(valid1)
                                .setContentGeneration(gen1)
                                .build(),
                        GcsItemId.builder()
                                .setBucketName(bucket)
                                .setObjectName(stale)
                                .setContentGeneration(staleGen + 1)
                                .build(),
                        GcsItemId.builder()
                                .setBucketName(bucket)
                                .setObjectName(valid2)
                                .setContentGeneration(gen2)
                                .build());

        IOException exception = assertThrows(IOException.class, () -> gcsClient.deleteObjects(batch));

        assertThat(exception).hasMessageThat().contains("Generation mismatch");
        assertThat(storage.get(BlobId.of(bucket, valid1))).isNull();
        assertThat(storage.get(BlobId.of(bucket, valid2))).isNull();
        assertThat(storage.get(BlobId.of(bucket, stale)).getGeneration()).isEqualTo(staleGen);
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void deleteObjects_overGrpc_deletesObjects() throws IOException {
        String bucket = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        String prefix = "it-delete-objects-grpc-" + UUID.randomUUID() + "/";
        List<GcsItemId> toDelete = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            String name = prefix + "obj-" + i + ".txt";
            createBlobForCleanup(bucket, name, TEST_FILE_CONTENT);
            toDelete.add(GcsItemId.builder().setBucketName(bucket).setObjectName(name).build());
        }

        try (GcsFileSystemImpl grpcFs =
                createFileSystem(
                        GcsClientOptions.builder()
                                .setProtocol(GcsClientOptions.Protocol.GRPC)
                                .build())) {
            grpcFs.getGcsClient().deleteObjects(toDelete);
        }
        for (GcsItemId id : toDelete) {
            assertThat(storage.get(BlobId.of(bucket, id.getObjectName().get()))).isNull();
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "gcs.integration.test.project-id", matches = ".+")
    void deleteBucket_nonEmptyBucket_throwsDirectoryNotEmptyException() throws IOException {
        String bucketName = "test-delete-bucket-" + UUID.randomUUID();
        bucketsToDelete.add(bucketName);
        GcsClient gcsClient = gcsFileSystem.getGcsClient();
        gcsClient.createBucket(bucketName);
        TestWriteContext ctx = new TestWriteContext(bucketName, blobsToDelete);
        writeObject(ctx.itemId, TEST_FILE_CONTENT);
        GcsItemId bucketId = GcsItemId.builder().setBucketName(bucketName).build();

        DirectoryNotEmptyException exception =
                assertThrows(
                        DirectoryNotEmptyException.class, () -> gcsClient.deleteBucket(bucketId));

        assertThat(exception.getFile()).isEqualTo("gs://" + bucketName);
        assertThat(storage.get(bucketName)).isNotNull();
    }

    @Test
    @EnabledIfSystemProperty(named = "gcs.integration.test.project-id", matches = ".+")
    void deleteBucket_nonEmptyBucketOverGrpc_throwsDirectoryNotEmptyException() throws IOException {
        String bucketName = "test-delete-bucket-" + UUID.randomUUID();
        bucketsToDelete.add(bucketName);
        gcsFileSystem.getGcsClient().createBucket(bucketName);
        TestWriteContext ctx = new TestWriteContext(bucketName, blobsToDelete);
        writeObject(ctx.itemId, TEST_FILE_CONTENT);
        GcsItemId bucketId = GcsItemId.builder().setBucketName(bucketName).build();
        try (GcsFileSystemImpl grpcFileSystem =
                createFileSystem(
                        GcsClientOptions.builder()
                                .setProtocol(GcsClientOptions.Protocol.GRPC)
                                .build())) {
            GcsClient grpcClient = grpcFileSystem.getGcsClient();

            DirectoryNotEmptyException exception =
                    assertThrows(
                            DirectoryNotEmptyException.class,
                            () -> grpcClient.deleteBucket(bucketId));

            assertThat(exception.getFile()).isEqualTo("gs://" + bucketName);
            assertThat(storage.get(bucketName)).isNotNull();
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "gcs.integration.test.project-id", matches = ".+")
    void deleteBucket_emptyBucket_deletesBucket() throws IOException {
        String bucketName = "test-delete-bucket-" + UUID.randomUUID();
        // Registered for cleanup in case deleteBucket fails; tearDown ignores a missing bucket.
        bucketsToDelete.add(bucketName);
        GcsClient gcsClient = gcsFileSystem.getGcsClient();
        gcsClient.createBucket(bucketName);
        GcsItemId bucketId = GcsItemId.builder().setBucketName(bucketName).build();

        gcsClient.deleteBucket(bucketId);

        assertThat(storage.get(bucketName)).isNull();
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void delete_flatFileMissingAndImplicitParentRepair() throws IOException {
        String bucket = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        String repairedParent = "it-delete repair-" + UUID.randomUUID() + "/";
        String repairedFile = repairedParent + "file 100%#?.txt";
        blobsToDelete.add(BlobId.of(bucket, repairedParent));
        createBlobForCleanup(bucket, repairedFile, TEST_FILE_CONTENT);

        GcsItemId fileId = GcsItemId.builder().setBucketName(bucket).setObjectName(repairedFile).build();
        gcsFileSystem.delete(fileId.toUri(), false);

        assertThat(storage.get(BlobId.of(bucket, repairedFile))).isNull();
        assertThrows(FileNotFoundException.class, () -> gcsFileSystem.delete(fileId, false));
        GcsFileInfo parentInfo = gcsFileSystem.getFileInfo(
                GcsItemId.builder().setBucketName(bucket).setObjectName(repairedParent).build());
        assertThat(parentInfo.getItemInfo().getItemType())
                .isEqualTo(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY);
        assertThat(parentInfo.getItemInfo().getSize()).isEqualTo(0L);

        String unrepairedParent = "it-delete-norepair-" + UUID.randomUUID() + "/";
        String unrepairedFile = unrepairedParent + "only.txt";
        createBlobForCleanup(bucket, unrepairedFile, TEST_FILE_CONTENT);
        try (GcsFileSystemImpl noRepairFs =
                createFileSystem(
                        GcsFileSystemOptions.builder()
                                .setAutoRepairImplicitDirectoriesEnabled(false))) {
            noRepairFs.delete(gcsUri(bucket, unrepairedFile), false);
            assertThat(storage.get(BlobId.of(bucket, unrepairedFile))).isNull();
            assertThrows(
                    FileNotFoundException.class,
                    () -> noRepairFs.getFileInfo(gcsUri(bucket, unrepairedParent)));
        }
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void delete_flatNonRecursiveDirectory_enforcesEmptiness() throws IOException {
        String bucket = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        String dir = "it-delete-flat-nonrec-" + UUID.randomUUID() + "/";
        String child = dir + "child.txt";
        createBlobForCleanup(bucket, dir, new byte[0]);
        createBlobForCleanup(bucket, child, TEST_FILE_CONTENT);
        URI dirUri = gcsUri(bucket, dir);

        assertThrows(DirectoryNotEmptyException.class, () -> gcsFileSystem.delete(dirUri, false));
        gcsFileSystem.delete(gcsUri(bucket, child), false);
        gcsFileSystem.delete(dirUri, false);
        assertThat(storage.get(BlobId.of(bucket, dir))).isNull();
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void delete_flatNonRecursiveNonEmptyDirectoryObject_throwsAndKeepsObject() throws IOException {
        String bucket = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        // An object named like a directory that holds data and has no children.
        String nonEmptyObj = "it-delete-flat-nonempty-" + UUID.randomUUID() + "/";
        createBlobForCleanup(bucket, nonEmptyObj, TEST_FILE_CONTENT);

        assertThrows(
                DirectoryNotEmptyException.class,
                () -> gcsFileSystem.delete(gcsUri(bucket, nonEmptyObj), false));
        assertThat(storage.get(BlobId.of(bucket, nonEmptyObj))).isNotNull();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 15})
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void delete_flatRecursiveNestedDirectory_deletesAllFilesAndPlaceholders(int batchThreads)
            throws IOException {
        String bucket = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        String root = "it-delete-flat-rec-" + UUID.randomUUID() + "/";
        List<String> dirs = List.of(root, root + "sub/", root + "sub/deep/");
        List<String> files = List.of(root + "a.txt", root + "sub/deep/b.txt");
        dirs.forEach(d -> createBlobForCleanup(bucket, d, new byte[0]));
        files.forEach(f -> createBlobForCleanup(bucket, f, TEST_FILE_CONTENT));

        try (GcsFileSystemImpl fs =
                createFileSystem(GcsClientOptions.builder().setBatchThreads(batchThreads).build())) {
            fs.delete(gcsUri(bucket, root), true);
        }
        dirs.forEach(d -> assertThat(storage.get(BlobId.of(bucket, d))).isNull());
        files.forEach(f -> assertThat(storage.get(BlobId.of(bucket, f))).isNull());
    }

    @ParameterizedTest
    @EnumSource(
            value = GcsClientOptions.Protocol.class,
            names = {"HTTP", "GRPC"})
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void delete_flatRecursiveMultiBatch_deletesAllOverHttpAndGrpc(GcsClientOptions.Protocol protocol)
            throws IOException {
        String bucket = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        String root = "it-delete-flat-multibatch-" + UUID.randomUUID() + "/";
        List<String> dirs = List.of(root, root + "sub/", root + "sub/deep/");
        List<String> files =
                List.of(
                        root + "f0.txt",
                        root + "f1.txt",
                        root + "f2.txt",
                        root + "sub/f3.txt",
                        root + "sub/deep/f4.txt",
                        root + "sub/deep/f5.txt");
        dirs.forEach(d -> createBlobForCleanup(bucket, d, new byte[0]));
        files.forEach(f -> createBlobForCleanup(bucket, f, TEST_FILE_CONTENT));

        try (GcsFileSystemImpl fs =
                createFileSystem(
                        GcsClientOptions.builder()
                                .setProtocol(protocol)
                                .setBatchThreads(2)
                                .setMaxRequestsPerBatch(2)
                                .build())) {
            fs.delete(gcsUri(bucket, root), true);
        }
        dirs.forEach(d -> assertThat(storage.get(BlobId.of(bucket, d))).isNull());
        files.forEach(f -> assertThat(storage.get(BlobId.of(bucket, f))).isNull());
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void delete_hnsNonRecursiveDirectory_enforcesEmptinessAndHandlesLegacyPlaceholders()
            throws IOException {
        String bucket = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        String root = "it-delete-hns-nonrec-" + UUID.randomUUID() + "/";
        String childFolder = root + " child /";
        registerFolderForCleanup(bucket, root);
        registerFolderForCleanup(bucket, childFolder);
        GcsItemId childId = GcsItemId.builder().setBucketName(bucket).setObjectName(childFolder).build();
        gcsFileSystem.mkdirs(childId);

        assertThrows(
                DirectoryNotEmptyException.class,
                () -> gcsFileSystem.delete(gcsUri(bucket, root), false));
        gcsFileSystem.delete(childId.toUri(), false);
        gcsFileSystem.delete(gcsUri(bucket, root), false);
        assertThrows(
                FileNotFoundException.class, () -> gcsFileSystem.getFileInfo(gcsUri(bucket, root)));

        String legacyZero = "it-delete-hns-legacy0-" + UUID.randomUUID() + "/";
        registerFolderForCleanup(bucket, legacyZero);
        createBlobForCleanup(bucket, legacyZero, new byte[0]);
        gcsFileSystem.delete(gcsUri(bucket, legacyZero), false);
        assertThat(storage.get(BlobId.of(bucket, legacyZero))).isNull();

        String nonEmptyObj = "it-delete-hns-nonempty-" + UUID.randomUUID() + "/";
        registerFolderForCleanup(bucket, nonEmptyObj);
        createBlobForCleanup(bucket, nonEmptyObj, TEST_FILE_CONTENT);
        assertThrows(
                DirectoryNotEmptyException.class,
                () -> gcsFileSystem.delete(gcsUri(bucket, nonEmptyObj), false));
        assertThat(storage.get(BlobId.of(bucket, nonEmptyObj))).isNotNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void delete_hnsRecursiveDirectory_deletesSubtree(boolean hnsRecursiveDeleteEnabled)
            throws IOException {
        String bucket = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        String root = "it-delete-hns-rec-" + UUID.randomUUID() + "/";
        String deep = root + "sub/deep/";
        registerFolderForCleanup(bucket, root);
        registerFolderForCleanup(bucket, root + "sub/");
        registerFolderForCleanup(bucket, deep);
        gcsFileSystem.mkdirs(gcsUri(bucket, deep));
        createBlobForCleanup(bucket, root, new byte[0]);
        createBlobForCleanup(bucket, root + "a.txt", TEST_FILE_CONTENT);
        createBlobForCleanup(bucket, deep + "b.txt", TEST_FILE_CONTENT);

        try (GcsFileSystemImpl fs =
                createFileSystem(
                        GcsFileSystemOptions.builder()
                                .setHnsRecursiveDeleteEnabled(hnsRecursiveDeleteEnabled))) {
            fs.delete(gcsUri(bucket, root), true);
            assertThat(storage.get(BlobId.of(bucket, root))).isNull();
            assertThat(storage.get(BlobId.of(bucket, deep + "b.txt"))).isNull();
            assertThrows(
                    FileNotFoundException.class, () -> fs.getFileInfo(gcsUri(bucket, root)));
        }
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void delete_hnsSingleFileAndMissingPath_deletesFileAndThrowsOnMissing() throws IOException {
        String bucket = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        String root = "it-delete-hns-file-" + UUID.randomUUID() + "/";
        String file = root + "only.txt";
        registerFolderForCleanup(bucket, root);
        createBlobForCleanup(bucket, file, TEST_FILE_CONTENT);
        URI fileUri = gcsUri(bucket, file);

        gcsFileSystem.delete(fileUri, false);

        assertThat(storage.get(BlobId.of(bucket, file))).isNull();
        assertThat(gcsFileSystem.getFileInfo(gcsUri(bucket, root)).getItemInfo().getItemType())
                .isEqualTo(GcsItemInfo.ItemType.NATIVE_FOLDER);
        assertThrows(FileNotFoundException.class, () -> gcsFileSystem.delete(fileUri, false));
    }

    @Test
    @EnabledIfSystemProperty(named = "gcs.integration.test.project-id", matches = ".+")
    void delete_ephemeralFlatAndHnsBuckets_respectsBucketDeleteEnabledFlag() throws IOException {
        String flatBucket = "it-fs-delete-flat-" + UUID.randomUUID();
        bucketsToDelete.add(flatBucket);
        gcsFileSystem.getGcsClient().createBucket(flatBucket);
        createBlobForCleanup(flatBucket, "a/file.txt", TEST_FILE_CONTENT);
        URI flatBucketUri = URI.create("gs://" + flatBucket);

        assertThrows(
                DirectoryNotEmptyException.class, () -> gcsFileSystem.delete(flatBucketUri, false));
        gcsFileSystem.delete(flatBucketUri, true);
        assertThat(storage.get(BlobId.of(flatBucket, "a/file.txt"))).isNull();
        assertThat(storage.get(flatBucket)).isNotNull();

        String hnsBucket = "it-fs-delete-hns-" + UUID.randomUUID();
        bucketsToDelete.add(hnsBucket);
        gcsFileSystem
                .getGcsClient()
                .createBucket(
                        hnsBucket,
                        GcsCreateBucketOptions.builder()
                                .setHierarchicalNamespaceEnabled(true)
                                .build());
        gcsFileSystem.mkdirs(gcsUri(hnsBucket, "dir/sub/"));
        createBlobForCleanup(hnsBucket, "dir/sub/file.txt", TEST_FILE_CONTENT);

        try (GcsFileSystemImpl bucketDeleteFs =
                createFileSystem(GcsFileSystemOptions.builder().setBucketDeleteEnabled(true))) {
            bucketDeleteFs.delete(flatBucketUri, false);
            bucketDeleteFs.delete(URI.create("gs://" + hnsBucket), true);
            assertThat(storage.get(flatBucket)).isNull();
            assertThat(storage.get(hnsBucket)).isNull();
        }
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void moveObject_sameBucketAndPreconditions_movesAndEnforcesGenerations() throws IOException {
        String bucket = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        String prefix = "it-client-move-" + UUID.randomUUID() + "/";
        String srcName = prefix + "src.txt";
        String dstName = prefix + "dst.txt";
        String existingDstName = prefix + "existing.txt";
        createBlobForCleanup(bucket, srcName, TEST_FILE_CONTENT);
        createBlobForCleanup(bucket, existingDstName, TEST_FILE_CONTENT);
        blobsToDelete.add(BlobId.of(bucket, dstName));
        GcsClient gcsClient = gcsFileSystem.getGcsClient();

        GcsItemId srcId = GcsItemId.builder().setBucketName(bucket).setObjectName(srcName).build();
        long srcGen = gcsClient.getGcsItemInfo(srcId).getContentGeneration().orElseThrow();
        GcsItemId staleSrcId = itemIdWithGeneration(bucket, srcName, srcGen + 1);
        GcsItemId dstZeroId = itemIdWithGeneration(bucket, dstName, 0L);
        GcsItemId existingDstZeroId = itemIdWithGeneration(bucket, existingDstName, 0L);

        assertThrows(
                FileAlreadyExistsException.class,
                () -> gcsClient.moveObject(srcId, existingDstZeroId));
        // A stale source generation must stay a plain 412: RenameUtil tells it apart from an
        // existing destination and from a missing source.
        IOException staleGenerationFailure =
                assertThrows(IOException.class, () -> gcsClient.moveObject(staleSrcId, dstZeroId));
        assertThat(staleGenerationFailure).isNotInstanceOf(FileAlreadyExistsException.class);
        assertThat(staleGenerationFailure).isNotInstanceOf(FileNotFoundException.class);
        assertThat(
                        GcsExceptionUtil.getStorageException(staleGenerationFailure)
                                .map(StorageException::getCode))
                .hasValue(412);
        assertThat(storage.get(BlobId.of(bucket, srcName))).isNotNull();

        GcsItemId srcWithGen = itemIdWithGeneration(bucket, srcName, srcGen);
        gcsClient.moveObject(srcWithGen, dstZeroId);

        assertThat(storage.get(BlobId.of(bucket, srcName))).isNull();
        assertThat(storage.readAllBytes(BlobId.of(bucket, dstName))).isEqualTo(TEST_FILE_CONTENT);
        assertThrows(
                FileNotFoundException.class, () -> gcsClient.moveObject(srcWithGen, dstZeroId));
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void moveObjectWithRetryRecovery_replayedWithListedInfo_recoversWithoutError()
            throws IOException {
        String bucket = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        String prefix = "it-client-move-replay-" + UUID.randomUUID() + "/";
        String srcName = prefix + "src.txt";
        String dstName = prefix + "dst.txt";
        createBlobForCleanup(bucket, srcName, TEST_FILE_CONTENT);
        blobsToDelete.add(BlobId.of(bucket, dstName));
        GcsClient gcsClient = gcsFileSystem.getGcsClient();
        GcsItemId prefixId =
                GcsItemId.builder().setBucketName(bucket).setObjectName(prefix).build();
        GcsItemId dstId = GcsItemId.builder().setBucketName(bucket).setObjectName(dstName).build();
        // List the source as a directory rename does, so that its checksums come from a listing.
        List<GcsItemInfo> listedItems =
                gcsClient
                        .listObjectsPage(prefixId, FlatNamespaceStrategyImpl.RENAME_LIST_OPTIONS)
                        .getItems();
        assertThat(listedItems).hasSize(1);
        GcsItemInfo listedSrcInfo = listedItems.get(0);

        RenameUtil.moveObjectWithRetryRecovery(gcsClient, listedSrcInfo, dstId);
        // Replay the move with the same listed info, as a retry after a lost response does: the
        // source is gone, and the checksums of the destination are read with a get.
        RenameUtil.moveObjectWithRetryRecovery(gcsClient, listedSrcInfo, dstId);

        assertThat(storage.get(BlobId.of(bucket, srcName))).isNull();
        assertThat(storage.readAllBytes(BlobId.of(bucket, dstName))).isEqualTo(TEST_FILE_CONTENT);
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void rename_flatFileIntoDirAndConflictErrors_movesAndValidates() throws IOException {
        String bucket = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        String prefix = "it-fs-rename-" + UUID.randomUUID() + "/";
        // Renaming a file out of the implicit prefix directory creates its placeholder object.
        blobsToDelete.add(BlobId.of(bucket, prefix));
        String src = prefix + "src.txt";
        String renamed = prefix + "renamed.txt";
        String targetDir = prefix + "target-dir/";
        String movedInDir = targetDir + "renamed.txt";
        String existingDst = prefix + "existing.txt";
        createBlobForCleanup(bucket, src, TEST_FILE_CONTENT);
        createBlobForCleanup(bucket, targetDir, new byte[0]);
        createBlobForCleanup(bucket, existingDst, TEST_FILE_CONTENT);
        blobsToDelete.add(BlobId.of(bucket, renamed));
        blobsToDelete.add(BlobId.of(bucket, movedInDir));

        gcsFileSystem.rename(
                URI.create("gs://" + bucket + "/" + src),
                URI.create("gs://" + bucket + "/" + renamed));
        assertThat(storage.get(BlobId.of(bucket, src))).isNull();
        assertThat(storage.readAllBytes(BlobId.of(bucket, renamed))).isEqualTo(TEST_FILE_CONTENT);

        GcsRenameOptions moveIntoExistingDir =
                GcsRenameOptions.builder().setMoveIntoExistingDirectory(true).build();
        assertThrows(
                FileAlreadyExistsException.class,
                () ->
                        gcsFileSystem.rename(
                                URI.create("gs://" + bucket + "/" + renamed),
                                URI.create("gs://" + bucket + "/" + targetDir)));
        gcsFileSystem.rename(
                URI.create("gs://" + bucket + "/" + renamed),
                URI.create("gs://" + bucket + "/" + targetDir),
                moveIntoExistingDir);
        assertThat(storage.get(BlobId.of(bucket, renamed))).isNull();
        assertThat(storage.readAllBytes(BlobId.of(bucket, movedInDir)))
                .isEqualTo(TEST_FILE_CONTENT);

        assertThrows(
                FileAlreadyExistsException.class,
                () ->
                        gcsFileSystem.rename(
                                URI.create("gs://" + bucket + "/" + movedInDir),
                                URI.create("gs://" + bucket + "/" + existingDst)));
        assertThrows(
                FileNotFoundException.class,
                () ->
                        gcsFileSystem.rename(
                                URI.create("gs://" + bucket + "/" + prefix + "missing.txt"),
                                URI.create("gs://" + bucket + "/" + prefix + "dst.txt")));
        assertThrows(
                FileNotFoundException.class,
                () ->
                        gcsFileSystem.rename(
                                URI.create("gs://" + bucket + "/" + movedInDir),
                                URI.create("gs://" + bucket + "/" + prefix + "no-parent/dst.txt")));
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_TEST_BUCKET_PROPERTY, matches = ".+")
    void rename_flatNestedDirectoryWithMarkerAndImplicitParentRepair_movesAndRepairs()
            throws IOException {
        String bucket = System.getProperty(GCS_INTEGRATION_TEST_BUCKET_PROPERTY);
        String prefix = "it-fs-rename-dir-" + UUID.randomUUID() + "/";
        // Renaming a directory out of the implicit prefix directory creates its placeholder object.
        blobsToDelete.add(BlobId.of(bucket, prefix));
        String srcDir = prefix + "src-dir/";
        String dstDir = prefix + "dst-dir/";
        String emptySrc = prefix + "empty-src/";
        String emptyDst = prefix + "empty-dst/";
        createBlobForCleanup(bucket, srcDir, new byte[0]);
        createBlobForCleanup(bucket, srcDir + "part-0.txt", TEST_FILE_CONTENT);
        createBlobForCleanup(bucket, srcDir + "sub/part-1.txt", TEST_FILE_CONTENT);
        createBlobForCleanup(bucket, srcDir + "_SUCCESS", new byte[0]);
        createBlobForCleanup(bucket, emptySrc, new byte[0]);
        for (String dstObj :
                List.of(
                        dstDir,
                        dstDir + "part-0.txt",
                        dstDir + "sub/part-1.txt",
                        dstDir + "_SUCCESS",
                        emptyDst)) {
            blobsToDelete.add(BlobId.of(bucket, dstObj));
        }

        try (GcsFileSystemImpl markerFs =
                createFileSystem(GcsFileSystemOptions.builder().setMarkerFilePattern("_SUCCESS"))) {
            markerFs.rename(
                    URI.create("gs://" + bucket + "/" + srcDir),
                    URI.create("gs://" + bucket + "/" + dstDir));

            assertThat(storage.get(BlobId.of(bucket, srcDir))).isNull();
            assertThat(storage.get(BlobId.of(bucket, srcDir + "part-0.txt"))).isNull();
            assertThat(storage.get(BlobId.of(bucket, dstDir))).isNotNull();
            assertThat(storage.readAllBytes(BlobId.of(bucket, dstDir + "sub/part-1.txt")))
                    .isEqualTo(TEST_FILE_CONTENT);
            assertThat(storage.get(BlobId.of(bucket, dstDir + "_SUCCESS"))).isNotNull();

            markerFs.rename(
                    URI.create("gs://" + bucket + "/" + emptySrc),
                    URI.create("gs://" + bucket + "/" + emptyDst));
            assertThat(storage.get(BlobId.of(bucket, emptySrc))).isNull();
            assertThat(storage.get(BlobId.of(bucket, emptyDst))).isNotNull();
        }

        String implicitParent = prefix + "implicit-parent/";
        String onlyFile = implicitParent + "only.txt";
        String movedOut = prefix + "moved-out.txt";
        blobsToDelete.add(BlobId.of(bucket, implicitParent));
        blobsToDelete.add(BlobId.of(bucket, movedOut));
        createBlobForCleanup(bucket, onlyFile, TEST_FILE_CONTENT);

        gcsFileSystem.rename(
                URI.create("gs://" + bucket + "/" + onlyFile),
                URI.create("gs://" + bucket + "/" + movedOut));

        assertThat(storage.get(BlobId.of(bucket, onlyFile))).isNull();
        assertThat(storage.readAllBytes(BlobId.of(bucket, movedOut))).isEqualTo(TEST_FILE_CONTENT);
        Blob repairedParent = storage.get(BlobId.of(bucket, implicitParent));
        assertThat(repairedParent).isNotNull();
        assertThat(repairedParent.getSize()).isEqualTo(0L);
    }

    @Test
    @EnabledIfSystemProperty(named = GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY, matches = ".+")
    void rename_hnsFileNativeFoldersAndErrors_renamesAtomically() throws IOException {
        String bucket = System.getProperty(GCS_INTEGRATION_HNS_TEST_BUCKET_PROPERTY);
        String prefix = "it-fs-rename-hns-" + UUID.randomUUID() + "/";
        String srcFile = prefix + "file.txt";
        String renamedFile = prefix + "file-renamed.txt";
        String existingFile = prefix + "existing.txt";
        String targetFolder = prefix + "target-folder/";
        String srcFolder = prefix + "src-folder/";
        String dstFolder = prefix + "dst-folder/";
        String emptySrcFolder = prefix + "empty-folder/";
        String emptyDstFolder = prefix + "empty-folder-renamed/";
        for (String folder :
                List.of(
                        prefix,
                        targetFolder,
                        srcFolder,
                        srcFolder + "nested/",
                        dstFolder,
                        dstFolder + "nested/",
                        emptySrcFolder,
                        emptyDstFolder)) {
            registerFolderForCleanup(bucket, folder);
        }
        gcsFileSystem.mkdirs(URI.create("gs://" + bucket + "/" + targetFolder));
        gcsFileSystem.mkdirs(URI.create("gs://" + bucket + "/" + srcFolder + "nested/"));
        gcsFileSystem.mkdirs(URI.create("gs://" + bucket + "/" + emptySrcFolder));
        createBlobForCleanup(bucket, srcFile, TEST_FILE_CONTENT);
        createBlobForCleanup(bucket, existingFile, TEST_FILE_CONTENT);
        createBlobForCleanup(bucket, srcFolder + "nested/data.txt", TEST_FILE_CONTENT);
        blobsToDelete.add(BlobId.of(bucket, renamedFile));
        blobsToDelete.add(BlobId.of(bucket, targetFolder + "file-renamed.txt"));
        blobsToDelete.add(BlobId.of(bucket, dstFolder + "nested/data.txt"));

        gcsFileSystem.rename(
                URI.create("gs://" + bucket + "/" + srcFile),
                URI.create("gs://" + bucket + "/" + renamedFile));
        assertThat(storage.get(BlobId.of(bucket, srcFile))).isNull();
        assertThat(storage.readAllBytes(BlobId.of(bucket, renamedFile)))
                .isEqualTo(TEST_FILE_CONTENT);

        GcsRenameOptions moveIntoExistingDir =
                GcsRenameOptions.builder().setMoveIntoExistingDirectory(true).build();
        assertThrows(
                FileAlreadyExistsException.class,
                () ->
                        gcsFileSystem.rename(
                                URI.create("gs://" + bucket + "/" + renamedFile),
                                URI.create("gs://" + bucket + "/" + targetFolder)));
        gcsFileSystem.rename(
                URI.create("gs://" + bucket + "/" + renamedFile),
                URI.create("gs://" + bucket + "/" + targetFolder),
                moveIntoExistingDir);
        assertThat(storage.readAllBytes(BlobId.of(bucket, targetFolder + "file-renamed.txt")))
                .isEqualTo(TEST_FILE_CONTENT);

        gcsFileSystem.rename(
                URI.create("gs://" + bucket + "/" + srcFolder),
                URI.create("gs://" + bucket + "/" + dstFolder));
        assertThrows(
                FileNotFoundException.class,
                () -> gcsFileSystem.getFileInfo(URI.create("gs://" + bucket + "/" + srcFolder)));
        assertThat(
                        gcsFileSystem
                                .getFileInfo(URI.create("gs://" + bucket + "/" + dstFolder))
                                .getItemInfo()
                                .getItemType())
                .isEqualTo(GcsItemInfo.ItemType.NATIVE_FOLDER);
        assertThat(storage.readAllBytes(BlobId.of(bucket, dstFolder + "nested/data.txt")))
                .isEqualTo(TEST_FILE_CONTENT);

        gcsFileSystem.rename(
                URI.create("gs://" + bucket + "/" + emptySrcFolder),
                URI.create("gs://" + bucket + "/" + emptyDstFolder));
        assertThrows(
                FileNotFoundException.class,
                () ->
                        gcsFileSystem.getFileInfo(
                                URI.create("gs://" + bucket + "/" + emptySrcFolder)));
        assertThat(
                        gcsFileSystem
                                .getFileInfo(URI.create("gs://" + bucket + "/" + emptyDstFolder))
                                .getItemInfo()
                                .getItemType())
                .isEqualTo(GcsItemInfo.ItemType.NATIVE_FOLDER);

        assertThrows(
                FileAlreadyExistsException.class,
                () ->
                        gcsFileSystem.rename(
                                URI.create(
                                        "gs://" + bucket + "/" + targetFolder + "file-renamed.txt"),
                                URI.create("gs://" + bucket + "/" + existingFile)));
        assertThrows(
                FileNotFoundException.class,
                () ->
                        gcsFileSystem.rename(
                                URI.create("gs://" + bucket + "/" + prefix + "missing.txt"),
                                URI.create("gs://" + bucket + "/" + prefix + "dst.txt")));
    }

    private static URI gcsUri(String bucket, String path) {
        return URI.create("gs://" + bucket + "/" + path);
    }

    private void createBlobForCleanup(String bucket, String objectName, byte[] content) {
        BlobId blobId = BlobId.of(bucket, objectName);
        blobsToDelete.add(blobId);
        storage.create(BlobInfo.newBuilder(blobId).build(), content);
    }

    private static GcsItemId itemIdWithGeneration(String bucket, String objectName, long generation) {
        return GcsItemId.builder()
                .setBucketName(bucket)
                .setObjectName(objectName)
                .setContentGeneration(generation)
                .build();
    }

    private void registerFolderForCleanup(String bucket, String folderName) {
        foldersToDelete.add("projects/_/buckets/" + bucket + "/folders/" + folderName);
    }

    private void cleanupEphemeralBucket(String bucketName) {
        try {
            Bucket bucket = storage.get(bucketName);
            if (bucket == null) {
                return;
            }
            for (Blob blob : storage.list(bucketName).iterateAll()) {
                storage.delete(blob.getBlobId());
            }
            if (bucket.getHierarchicalNamespace() != null
                    && Boolean.TRUE.equals(bucket.getHierarchicalNamespace().getEnabled())) {
                List<String> bucketFolders = new ArrayList<>();
                try (StorageControlClient client = StorageControlClient.create()) {
                    for (Folder folder :
                            client.listFolders(
                                            ListFoldersRequest.newBuilder()
                                                    .setParent("projects/_/buckets/" + bucketName)
                                                    .build())
                                    .iterateAll()) {
                        bucketFolders.add(folder.getName());
                    }
                }
                deleteFoldersDeepestFirst(bucketFolders);
            }
            storage.delete(bucketName);
        } catch (Exception e) {
            LOG.warn("Failed to delete bucket {} during cleanup", bucketName, e);
        }
    }

    private static void deleteFoldersDeepestFirst(List<String> folderResourceNames) {
        if (folderResourceNames.isEmpty()) {
            return;
        }
        List<String> sortedFolders = new ArrayList<>(folderResourceNames);
        sortedFolders.sort(
                Comparator.comparingInt(
                                (String folder) ->
                                        CharMatcher.is('/')
                                                .countIn(UriUtil.removeTrailingSlash(folder)))
                        .thenComparingInt(String::length)
                        .reversed());
        try (StorageControlClient client = StorageControlClient.create()) {
            for (String folderResourceName : sortedFolders) {
                try {
                    client.deleteFolder(
                            DeleteFolderRequest.newBuilder().setName(folderResourceName).build());
                } catch (Exception e) {
                    LOG.warn("Failed to delete folder {} during cleanup", folderResourceName, e);
                }
            }
        } catch (Exception e) {
            LOG.warn("Failed to close StorageControlClient during cleanup", e);
        }
    }

    private GcsFileSystemImpl createFileSystem(GcsFileSystemOptions.Builder optionsBuilder) {
        GcsClientOptions.Builder clientBuilder = GcsClientOptions.builder();
        String projectId = System.getProperty("gcs.integration.test.project-id");
        if (projectId != null && !projectId.isEmpty()) {
            clientBuilder.setProjectId(projectId);
        }
        return new GcsFileSystemImpl(
                optionsBuilder.setGcsClientOptions(clientBuilder.build()).build());
    }

    private static class TestWriteContext {
        final String folderName;
        final String objectName;
        final URI uri;
        final GcsItemId itemId;

        TestWriteContext(String bucketName, List<BlobId> blobsToDelete) {
            this(bucketName, blobsToDelete, null);
        }

        TestWriteContext(String bucketName, List<BlobId> blobsToDelete, List<String> foldersToDelete) {
            this.folderName = "test-folder-" + UUID.randomUUID();
            this.objectName = folderName + "/test-file-" + UUID.randomUUID() + ".txt";
            this.uri = URI.create("gs://" + bucketName + "/" + objectName);
            this.itemId = GcsItemId.builder()
                    .setBucketName(bucketName)
                    .setObjectName(objectName)
                    .build();
            if (blobsToDelete != null) {
                blobsToDelete.add(BlobId.of(bucketName, objectName));
            }
            if (foldersToDelete != null) {
                foldersToDelete.add("projects/_/buckets/" + bucketName + "/folders/" + folderName);
            }
        }
    }

    private void writeObject(GcsItemId itemId, byte[] content) throws IOException {
        try (WritableByteChannel channel =
                gcsFileSystem.create(itemId, GcsWriteOptions.builder().build())) {
            ByteBuffer buffer = ByteBuffer.wrap(content);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
        }
    }

    /** Returns {@code dirUri} as-is, or with its trailing slash removed. */
    private static URI toInputUri(URI dirUri, boolean trailingSlash) {
        String uri = dirUri.toString();
        return trailingSlash ? dirUri : URI.create(uri.substring(0, uri.length() - 1));
    }

    private void createPlaceholderDirectory(String bucketName, String folderName) {
        BlobId placeholderId = BlobId.of(bucketName, folderName + "/");
        storage.create(BlobInfo.newBuilder(placeholderId).build());
        blobsToDelete.add(placeholderId);
    }

    private GcsFileSystemImpl createFileSystem(GcsClientOptions clientOptions) {
        GcsClientOptions.Builder builder = clientOptions.toBuilder();
        String projectId = System.getProperty("gcs.integration.test.project-id");
        if (projectId != null && !projectId.isEmpty()) {
            builder.setProjectId(projectId);
        }
        GcsFileSystemOptions options = GcsFileSystemOptions.builder()
                .setGcsClientOptions(builder.build())
                .build();
        return new GcsFileSystemImpl(options);
    }
}
