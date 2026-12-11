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
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Tests the default methods of {@link GcsFileSystem}. */
class GcsFileSystemTest {

  private static final URI DIR_URI = URI.create("gs://test-bucket/dir/");
  private static final URI DST_URI = URI.create("gs://test-bucket/dst/");
  private static final GcsItemId DIR_ITEM_ID =
      GcsItemId.builder().setBucketName("test-bucket").setObjectName("dir/").build();
  private static final GcsItemId DST_ITEM_ID =
      GcsItemId.builder().setBucketName("test-bucket").setObjectName("dst/").build();

  @Test
  void mkdirs_itemIdNotOverridden_throwsUnsupportedOperationException() {
    GcsFileSystem fileSystem = mock(GcsFileSystem.class, CALLS_REAL_METHODS);

    UnsupportedOperationException e =
        assertThrows(UnsupportedOperationException.class, () -> fileSystem.mkdirs(DIR_ITEM_ID));
    assertThat(e).hasMessageThat().startsWith("mkdirs is not supported by ");
  }

  @Test
  void mkdirs_uri_delegatesToItemIdOverload() throws IOException {
    GcsFileSystem fileSystem = mock(GcsFileSystem.class, CALLS_REAL_METHODS);
    doNothing().when(fileSystem).mkdirs(DIR_ITEM_ID);

    fileSystem.mkdirs(DIR_URI);

    verify(fileSystem).mkdirs(DIR_ITEM_ID);
  }

  @Test
  void mkdirs_uriWithItemIdNotOverridden_throwsUnsupportedOperationException() {
    GcsFileSystem fileSystem = mock(GcsFileSystem.class, CALLS_REAL_METHODS);

    assertThrows(UnsupportedOperationException.class, () -> fileSystem.mkdirs(DIR_URI));
  }

  @Test
  void mkdirs_nullUri_throwsNullPointerException() {
    GcsFileSystem fileSystem = mock(GcsFileSystem.class, CALLS_REAL_METHODS);

    assertThrows(NullPointerException.class, () -> fileSystem.mkdirs((URI) null));
  }

  @Test
  void listFileInfo_itemIdNotOverridden_throwsUnsupportedOperationException() {
    GcsFileSystem fileSystem = mock(GcsFileSystem.class, CALLS_REAL_METHODS);

    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class, () -> fileSystem.listFileInfo(DIR_ITEM_ID));
    assertThat(e).hasMessageThat().startsWith("listFileInfo is not supported by ");
  }

  @Test
  void listFileInfo_uri_delegatesToItemIdOverload() throws IOException {
    GcsFileSystem fileSystem = mock(GcsFileSystem.class, CALLS_REAL_METHODS);
    List<GcsFileInfo> expected = List.of(GcsFileInfo.createNotFound(DIR_ITEM_ID));
    doReturn(expected).when(fileSystem).listFileInfo(DIR_ITEM_ID);

    List<GcsFileInfo> actual = fileSystem.listFileInfo(DIR_URI);

    assertThat(actual).isSameInstanceAs(expected);
  }

  @Test
  void listFileInfo_uriWithItemIdNotOverridden_throwsUnsupportedOperationException() {
    GcsFileSystem fileSystem = mock(GcsFileSystem.class, CALLS_REAL_METHODS);

    assertThrows(UnsupportedOperationException.class, () -> fileSystem.listFileInfo(DIR_URI));
  }

  @Test
  void listFileInfo_nullUri_throwsNullPointerException() {
    GcsFileSystem fileSystem = mock(GcsFileSystem.class, CALLS_REAL_METHODS);

    assertThrows(NullPointerException.class, () -> fileSystem.listFileInfo((URI) null));
  }

  @Test
  void delete_defaultMethods_delegateUriAndThrowWhenUnimplemented() throws IOException {
    GcsFileSystem fileSystem = mock(GcsFileSystem.class, CALLS_REAL_METHODS);
    assertThat(
            assertThrows(
                UnsupportedOperationException.class, () -> fileSystem.delete(DIR_ITEM_ID, true)))
        .hasMessageThat()
        .startsWith("delete is not supported by ");
    assertThrows(UnsupportedOperationException.class, () -> fileSystem.delete(DIR_URI, false));
    assertThrows(NullPointerException.class, () -> fileSystem.delete((URI) null, false));

    GcsFileSystem delegatingFs = mock(GcsFileSystem.class, CALLS_REAL_METHODS);
    GcsItemId decodedId =
        GcsItemId.builder()
            .setBucketName("test-bucket")
            .setObjectName("my dir/a%b?c#d.txt")
            .build();
    doNothing().when(delegatingFs).delete(DIR_ITEM_ID, true);
    doNothing().when(delegatingFs).delete(decodedId, false);
    delegatingFs.delete(DIR_URI, true);
    delegatingFs.delete(URI.create("gs://test-bucket/my%20dir/a%25b%3Fc%23d.txt"), false);
    verify(delegatingFs).delete(DIR_ITEM_ID, true);
    verify(delegatingFs).delete(decodedId, false);
  }

  @Test
  void publicSignatures_containNoGuavaTypes() {
    ApiSignatureTestUtils.assertNoGuavaTypesInSignatures(
        GcsFileSystem.class,
        GcsFileSystemOptions.class,
        GcsFileSystemOptions.Builder.class,
        GcsRenameOptions.class,
        GcsRenameOptions.Builder.class,
        GcsRenameOptions.DEFAULT.getClass(),
        GcsRenameOptions.builder().getClass());
  }

  @Test
  void rename_itemIdWithOptionsNotOverridden_throwsUnsupportedOperationException() {
    GcsFileSystem fileSystem = mock(GcsFileSystem.class, CALLS_REAL_METHODS);

    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class,
            () -> fileSystem.rename(DIR_ITEM_ID, DST_ITEM_ID, GcsRenameOptions.DEFAULT));
    assertThat(e).hasMessageThat().startsWith("rename is not supported by ");
  }

  @Test
  void rename_itemIdWithoutOptions_delegatesWithDefaultOptions() throws IOException {
    GcsFileSystem fileSystem = mock(GcsFileSystem.class, CALLS_REAL_METHODS);
    doNothing().when(fileSystem).rename(DIR_ITEM_ID, DST_ITEM_ID, GcsRenameOptions.DEFAULT);

    fileSystem.rename(DIR_ITEM_ID, DST_ITEM_ID);

    verify(fileSystem).rename(DIR_ITEM_ID, DST_ITEM_ID, GcsRenameOptions.DEFAULT);
  }

  @Test
  void rename_uri_delegatesToItemIdOverloadWithDefaultOptions() throws IOException {
    GcsFileSystem fileSystem = mock(GcsFileSystem.class, CALLS_REAL_METHODS);
    doNothing().when(fileSystem).rename(DIR_ITEM_ID, DST_ITEM_ID, GcsRenameOptions.DEFAULT);

    fileSystem.rename(DIR_URI, DST_URI);

    verify(fileSystem).rename(DIR_ITEM_ID, DST_ITEM_ID, GcsRenameOptions.DEFAULT);
  }

  @Test
  void rename_uriWithOptions_forwardsOptionsToItemIdOverload() throws IOException {
    GcsFileSystem fileSystem = mock(GcsFileSystem.class, CALLS_REAL_METHODS);
    GcsRenameOptions options =
        GcsRenameOptions.builder().setMoveIntoExistingDirectory(true).build();
    doNothing().when(fileSystem).rename(DIR_ITEM_ID, DST_ITEM_ID, options);

    fileSystem.rename(DIR_URI, DST_URI, options);

    verify(fileSystem).rename(DIR_ITEM_ID, DST_ITEM_ID, options);
  }

  @Test
  void rename_percentEncodedUri_decodesAndDelegatesToItemIdOverload() throws IOException {
    GcsFileSystem fileSystem = mock(GcsFileSystem.class, CALLS_REAL_METHODS);
    GcsItemId expectedSrc =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("a b?c#d%e.txt").build();
    GcsItemId expectedDst =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("x y%20z.txt").build();
    doNothing().when(fileSystem).rename(expectedSrc, expectedDst, GcsRenameOptions.DEFAULT);

    fileSystem.rename(expectedSrc.toUri(), expectedDst.toUri());

    verify(fileSystem).rename(expectedSrc, expectedDst, GcsRenameOptions.DEFAULT);
  }

  @Test
  void rename_uriWithItemIdNotOverridden_throwsUnsupportedOperationException() {
    GcsFileSystem fileSystem = mock(GcsFileSystem.class, CALLS_REAL_METHODS);

    assertThrows(UnsupportedOperationException.class, () -> fileSystem.rename(DIR_URI, DST_URI));
    assertThrows(
        UnsupportedOperationException.class,
        () -> fileSystem.rename(DIR_URI, DST_URI, GcsRenameOptions.DEFAULT));
  }

  @Test
  void rename_nullUriOrOptions_throwsNullPointerException() {
    GcsFileSystem fileSystem = mock(GcsFileSystem.class, CALLS_REAL_METHODS);

    assertThrows(NullPointerException.class, () -> fileSystem.rename((URI) null, DST_URI));
    assertThrows(NullPointerException.class, () -> fileSystem.rename(DIR_URI, (URI) null));
    assertThrows(
        NullPointerException.class,
        () -> fileSystem.rename((URI) null, DST_URI, GcsRenameOptions.DEFAULT));
    assertThrows(
        NullPointerException.class,
        () -> fileSystem.rename(DIR_URI, (URI) null, GcsRenameOptions.DEFAULT));
    assertThrows(NullPointerException.class, () -> fileSystem.rename(DIR_URI, DST_URI, null));
    assertThrows(
        NullPointerException.class,
        () -> fileSystem.rename(URI.create("gs://test-bucket/a?b.txt"), DST_URI, null));
  }
}
