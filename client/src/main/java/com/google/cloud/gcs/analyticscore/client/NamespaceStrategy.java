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

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileAlreadyExistsException;
import java.util.List;

/**
 * Strategy interface for handling directory operations across different namespace models (Flat vs.
 * HNS).
 *
 * <p>Methods for directory operations will be added in follow-up PRs. These methods will include:
 *
 * <ul>
 *   <li>{@code boolean isDirectoryEmpty(GcsItemId id) throws IOException;}
 *   <li>{@code java.util.List<GcsItemInfo> listRecursive(GcsItemId id) throws IOException;}
 * </ul>
 */
interface NamespaceStrategy {

  /**
   * Creates a directory at the given {@link GcsItemId}, normalizing the trailing {@code "/"} as
   * required by the underlying namespace model. Succeeds when the directory's own resource exists
   * afterwards, whether this call created it or it already existed:
   *
   * <ul>
   *   <li><b>Flat namespace ({@link FlatNamespaceStrategyImpl})</b>: the resource is a 0-byte
   *       directory marker object ({@code "dir/"}). Succeeds if a 0-byte marker already exists, and
   *       throws {@link FileAlreadyExistsException} if a non-empty ({@code size > 0}) object
   *       already exists at the marker key, because the marker can't be created there.
   *   <li><b>Hierarchical namespace ({@link HierarchicalNamespaceStrategyImpl})</b>: the resource
   *       is a native folder ({@code "dir"}), created recursively via the Storage Control API.
   *       Succeeds if the folder already exists, including when a non-empty object named {@code
   *       "dir/"} exists, since GCS automatically creates the native folder when that object is
   *       written.
   * </ul>
   *
   * @param id the directory identifier (with or without a trailing {@code "/"})
   * @throws IllegalArgumentException if {@code id} does not represent a GCS object, or if its
   *     object name starts with {@code "/"} or contains consecutive {@code "/"} characters
   * @throws FileAlreadyExistsException if a non-empty object already exists at the directory marker
   *     path on a flat-namespace bucket
   * @throws FileNotFoundException if the target bucket does not exist
   * @throws AccessDeniedException if the caller lacks required GCS permissions
   * @throws IOException if an I/O error occurs during directory creation
   */
  void createDirectory(GcsItemId id) throws IOException;

  /**
   * Retrieves directory metadata for the given {@link GcsItemId}, inferring implicit directories on
   * flat-namespace buckets.
   *
   * @param id the item identifier for the directory
   * @return the {@link GcsItemInfo} representing the directory
   * @throws FileNotFoundException if the directory does not exist
   * @throws IOException if an I/O error occurs
   */
  default GcsItemInfo getDirectoryInfo(GcsItemId id) throws IOException {
    return getDirectoryInfo(id, /* inferImplicitDirectories= */ true);
  }

  /**
   * Retrieves directory metadata for the given {@link GcsItemId}.
   *
   * @param id the item identifier for the directory
   * @param inferImplicitDirectories if {@code false}, flat-namespace buckets only check for an
   *     explicit directory placeholder object ({@code dir/}) without prefix-listing child objects;
   *     HNS buckets always query the native folder resource
   * @return the {@link GcsItemInfo} representing the directory
   * @throws FileNotFoundException if the directory does not exist
   * @throws IOException if an I/O error occurs
   */
  GcsItemInfo getDirectoryInfo(GcsItemId id, boolean inferImplicitDirectories) throws IOException;

  /**
   * Lists the immediate children of the directory {@code id.toDirectoryId()}, fetching every page
   * of results. A bucket {@code id} lists the top level of the bucket.
   *
   * <p>The children are objects, including child placeholder objects such as {@code dir/sub/}, and
   * subdirectories without such an object, which are returned as inferred directories. Those are
   * implicit directories and, on hierarchical namespace buckets, folders. The directory's own
   * placeholder object is not returned, and each object name is returned once: an object wins over
   * an inferred directory with the same name.
   *
   * @param id the directory (with or without a trailing {@code "/"}) or bucket to list
   * @return an unmodifiable list of the immediate children in the order they were listed; empty for
   *     an existing empty directory or bucket
   * @throws FileNotFoundException if {@code id} is an object path and no directory exists there, or
   *     if the bucket does not exist
   * @throws AccessDeniedException if the caller lacks permission to list the directory
   * @throws InterruptedIOException if the calling thread is interrupted before a page of the
   *     listing is requested; its interrupt status stays set
   * @throws IOException if an I/O error occurs while listing
   */
  default List<GcsItemInfo> listDirectory(GcsItemId id) throws IOException {
    return completeDirectoryListing(id, listDirectoryFirstPage(id));
  }

  /**
   * Lists only the first page of {@code id.toDirectoryId()}. Callers that overlap listing with an
   * object lookup run this single-RPC call on the status pool and finish the listing on the calling
   * thread via {@link #completeDirectoryListing}.
   */
  GcsListPage<GcsItemInfo> listDirectoryFirstPage(GcsItemId id) throws IOException;

  /**
   * Finishes a directory listing started by {@link #listDirectoryFirstPage}, fetching any remaining
   * pages and verifying directory existence when nothing was listed.
   */
  List<GcsItemInfo> completeDirectoryListing(GcsItemId id, GcsListPage<GcsItemInfo> firstPage)
      throws IOException;

  /**
   * Returns whether deletes and renames should repair an implicit parent directory with a 0-byte
   * marker (see {@link GcsFileSystemOptions#isAutoRepairImplicitDirectoriesEnabled()}). Always
   * {@code false} on hierarchical namespace buckets.
   */
  boolean shouldAutoRepairImplicitDirectories();

  /** Deletes the directory described by {@code dirInfo}, recursively or only when empty. */
  void deleteDirectory(GcsItemInfo dirInfo, boolean recursive) throws IOException;

  /** Checks emptiness ({@code recursive=false}) or deletes all contents inside {@code bucketId}. */
  void deleteBucketContents(GcsItemId bucketId, boolean recursive) throws IOException;

  /**
   * Renames an existing directory (and all of its contents) to a destination directory within the
   * same bucket.
   *
   * <p>This method does not check whether the destination exists: callers must verify that no
   * directory exists at {@code dstDirId} before calling it. On flat-namespace buckets, if the
   * destination exists only implicitly (objects under the prefix but no placeholder object), each
   * object is moved with a precondition that its destination object does not exist, so only
   * clashing object names fail and the two directories end up partly merged.
   *
   * <p>On flat-namespace buckets the rename is not atomic: the objects are moved one by one, and
   * nothing is rolled back when a move fails. As in hadoop-connectors, a failed move does not stop
   * the other moves of its phase: they are all attempted, and the first failure is then thrown with
   * later failures suppressed. Marker files, which are moved in a second phase, are not moved after
   * such a failure. The directory is then left split between the source and the destination. On
   * hierarchical namespace buckets the folder is renamed by one folder rename operation.
   *
   * @param srcDirId the existing source directory identifier (with or without a trailing {@code
   *     "/"})
   * @param dstDirId the target destination directory identifier (with or without a trailing {@code
   *     "/"})
   * @throws IllegalArgumentException if either identifier is not a valid directory identifier, if
   *     they are in different buckets, if both name the same directory, or if one directory is
   *     inside the other
   * @throws FileNotFoundException if the source directory does not exist
   * @throws FileAlreadyExistsException if the destination directory already exists or, on
   *     flat-namespace buckets, if an object already exists at one of the destination paths
   * @throws AccessDeniedException if the caller lacks the required GCS permissions
   * @throws InterruptedIOException if the calling thread is interrupted; its interrupt status stays
   *     set
   * @throws IOException if either path has a {@code "."} or {@code ".."} segment, or if the
   *     directory cannot be renamed for another reason
   */
  void renameDirectory(GcsItemId srcDirId, GcsItemId dstDirId) throws IOException;
}
