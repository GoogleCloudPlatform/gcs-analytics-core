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

import com.google.cloud.gcs.analyticscore.common.telemetry.Telemetry;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.URI;
import java.nio.channels.WritableByteChannel;
import java.nio.file.AccessDeniedException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.util.List;
import java.util.Objects;

public interface GcsFileSystem extends AutoCloseable {

  /**
   * Opens an object for reading.
   *
   * @param gcsFileInfo Contains information about a GCS File.
   * @param options Fine-grained read options for behaviors of retries, decryption, etc.
   * @return A channel for reading from the given object.
   * @throws FileNotFoundException if the given path does not exist.
   * @throws IOException if object exists but cannot be opened.
   */
  VectoredSeekableByteChannel open(GcsFileInfo gcsFileInfo, GcsReadOptions options)
      throws IOException;

  /**
   * Opens an object for reading.
   *
   * @param gcsItemId gcs object identifier.
   * @param options Fine-grained read options for behaviors of retries, decryption, etc.
   * @return A channel for reading from the given object.
   * @throws FileNotFoundException if the given path does not exist.
   * @throws IOException if object exists but cannot be opened.
   */
  VectoredSeekableByteChannel open(GcsItemId gcsItemId, GcsReadOptions options) throws IOException;

  /**
   * Gets metadata for the given path, which may be an object, a directory, a bucket or the root.
   *
   * <p>As in hadoop-connectors, the bucket is the authority of {@code path} and the object name is
   * its percent-decoded path ({@link URI#getPath()}) without the leading {@code /}: {@code
   * gs://bucket/a%20b.txt} names the object {@code a b.txt}. In an object name, write {@code %} as
   * {@code %25}, {@code ?} as {@code %3F} and {@code #} as {@code %23}; {@link GcsItemId#toUri()}
   * builds such a URI from a name.
   *
   * @param path the {@code gs://} path to look up
   * @return metadata for the item at {@code path}; its {@link GcsFileInfo#getUri() URI} is built
   *     from the name of the item, so it can differ from {@code path} in form (the URI of a bucket
   *     always ends with {@code /})
   * @throws IllegalArgumentException if {@code path} is not a valid {@code gs://} URI (for example,
   *     {@code gs:///} or consecutive slashes), or if it has a query or a fragment
   * @throws FileNotFoundException if nothing exists at {@code path}
   * @throws IOException if the metadata cannot be fetched
   */
  GcsFileInfo getFileInfo(URI path) throws IOException;

  /**
   * Gets metadata for the given item, which may be an object, a directory, a bucket or the root.
   *
   * @param itemId the item to look up
   * @return metadata for the item
   * @throws FileNotFoundException if nothing exists at {@code itemId}
   * @throws IOException if the metadata cannot be fetched
   */
  GcsFileInfo getFileInfo(GcsItemId itemId) throws IOException;

  /**
   * Gets metadata for the object at the given path, without checking for a directory there.
   *
   * <p>Unlike {@link #getFileInfo(URI)}, this sends a single object metadata request and never
   * infers a directory. Use it when only an object is acceptable, for example before opening a file
   * for reading. {@code path} is parsed as in {@link #getFileInfo(URI)}: its path is
   * percent-decoded.
   *
   * @param path the {@code gs://} path of the object to look up
   * @return metadata for the object at {@code path}
   * @throws IllegalArgumentException if {@code path} is the root, a bucket or a directory path
   *     (ending in {@code /}), or is not a valid {@code gs://} URI as described in {@link
   *     #getFileInfo(URI)}
   * @throws FileNotFoundException if no object exists at {@code path}
   * @throws IOException if the metadata cannot be fetched
   */
  GcsFileInfo getFileInfoObject(URI path) throws IOException;

  /**
   * Gets metadata for the given object, without checking for a directory at its path.
   *
   * <p>Unlike {@link #getFileInfo(GcsItemId)}, this sends a single object metadata request and
   * never infers a directory. Use it when only an object is acceptable, for example before opening
   * a file for reading.
   *
   * @param itemId the object to look up
   * @return metadata for the object
   * @throws IllegalArgumentException if {@code itemId} is the root, a bucket or a directory (its
   *     object name ends in {@code /})
   * @throws FileNotFoundException if no object exists at {@code itemId}
   * @throws IOException if the metadata cannot be fetched
   */
  GcsFileInfo getFileInfoObject(GcsItemId itemId) throws IOException;

  /**
   * Lists the object, or the immediate children of the directory or bucket, at the given {@code
   * gs://} path.
   *
   * <p>Semantics follow {@link #listFileInfo(GcsItemId)}. {@code path} is parsed as in {@link
   * #getFileInfo(URI)}: its path is percent-decoded.
   *
   * <p>The default implementation parses {@code path} and calls {@link #listFileInfo(GcsItemId)}.
   *
   * @param path the {@code gs://} path of the object, directory or bucket to list
   * @return an unmodifiable list of the listed items, as described in {@link
   *     #listFileInfo(GcsItemId)}
   * @throws IllegalArgumentException if {@code path} is not a valid {@code gs://} URI (for example,
   *     {@code gs:///} or consecutive slashes), or if it has a query or a fragment
   * @throws FileNotFoundException if neither an object nor a directory exists at {@code path}, or
   *     if the bucket does not exist
   * @throws AccessDeniedException if the caller lacks permission to read or list {@code path}
   * @throws UnsupportedOperationException if {@code path} is the root ({@code gs:/}), or if this
   *     implementation does not support {@link #listFileInfo(GcsItemId)}
   * @throws InterruptedIOException if the calling thread is interrupted when this method is called
   *     (no request is sent), before a page of the listing is requested, or while it waits for the
   *     background listing (in all three cases, its interrupt status stays set), or if {@link
   *     #close()} interrupts a running background listing (the calling thread's interrupt status is
   *     not set)
   * @throws IOException if the object, bucket, folder or listing request fails
   */
  default List<GcsFileInfo> listFileInfo(URI path) throws IOException {
    return listFileInfo(UriUtil.getItemIdFromUri(path));
  }

  /**
   * Lists the given object, or the immediate children of the given directory or bucket.
   *
   * <p>If {@code itemId} names an existing object (its object name does not end in {@code /}), the
   * result holds only that object, even if a directory with the same name also exists. Otherwise
   * {@code itemId} is listed as a directory, and the result holds its immediate children:
   *
   * <ul>
   *   <li>Objects, including the placeholder objects of subdirectories (such as {@code dir/sub/}).
   *   <li>Subdirectories without a placeholder object, as {@link
   *       GcsItemInfo.ItemType#INFERRED_DIRECTORY} items. These are implicit directories and, on
   *       hierarchical namespace (HNS) buckets, folders. Such items have no timestamps; use {@link
   *       #getFileInfo(GcsItemId)} for the metadata of a folder.
   * </ul>
   *
   * <p>The placeholder object of the listed directory itself is not returned, so an existing empty
   * directory or bucket gives an empty list. The children are sorted by {@link
   * GcsFileInfo#getUri()}: shorter URI strings first, then in lexicographic order. Each item's URI
   * holds its object name percent-encoded where needed (for example, a space as {@code %20}), as
   * described in {@link GcsFileInfo#getUri()}.
   *
   * <p>A bucket is listed as an HNS bucket only when {@link GcsFileSystemOptions#isHnsApiEnabled()}
   * is {@code true} and the bucket metadata lookup ({@code storage.buckets.get}) succeeds; {@code
   * 401}/{@code 403} falls back to flat. When an HNS bucket is listed as a flat bucket, a folder
   * with no objects under it is not returned, and listing such a folder throws {@link
   * FileNotFoundException}.
   *
   * <p>Listing the root, which means listing buckets, is not supported. Calling this method during
   * or after {@link #close()} has implementation-defined behavior: on {@link GcsFileSystemImpl},
   * object-form paths fail with {@link java.util.concurrent.RejectedExecutionException} once the
   * status executor shuts down, while directory and bucket paths do not use that executor.
   *
   * <p>The default implementation throws {@link UnsupportedOperationException}, so that
   * implementations written against earlier versions of this interface keep compiling; {@link
   * GcsFileSystemImpl} overrides it.
   *
   * @param itemId the object, directory or bucket to list; any content generation is ignored
   * @return an unmodifiable list with the object, or with the children of the directory or bucket
   * @throws IllegalArgumentException if {@code itemId} has an empty bucket name with a non-empty
   *     object name, or if the bucket name can't be the authority of a URI
   * @throws FileNotFoundException if neither an object nor a directory exists at {@code itemId}, or
   *     if the bucket does not exist
   * @throws AccessDeniedException if the caller lacks permission to read or list {@code itemId}
   * @throws UnsupportedOperationException if {@code itemId} is the root, or if this implementation
   *     does not support listing
   * @throws InterruptedIOException if the calling thread is interrupted when this method is called
   *     (no request is sent), before a page of the listing is requested, or while it waits for the
   *     background listing (in all three cases, its interrupt status stays set), or if {@link
   *     #close()} interrupts a running background listing (the calling thread's interrupt status is
   *     not set)
   * @throws IOException if the object, bucket, folder or listing request fails
   */
  default List<GcsFileInfo> listFileInfo(GcsItemId itemId) throws IOException {
    throw new UnsupportedOperationException(
        "listFileInfo is not supported by " + getClass().getName());
  }

  /** Retrieve the options that were used to create this GcsFileSystem. */
  GcsFileSystemOptions getFileSystemOptions();

  /** Retrieve the gcs client used to create this GcsFileSystem. */
  GcsClient getGcsClient();

  /** Retrieve the telemetry instance used by this file system. */
  Telemetry getTelemetry();

  /** Returns the cache manager used by this file system. */
  AnalyticsCacheManager getCacheManager();

  /** Close the file system. */
  @Override
  void close();

  /**
   * Creates a new GCS object and returns a WritableByteChannel for writing to it.
   *
   * @param itemId the identity of the GCS object to be created
   * @param options configuration options for controlling upload strategies and integrity checks
   * @return a channel for writing data to the newly created object
   * @throws IllegalArgumentException if {@code itemId} does not represent a GCS object
   * @throws IOException if an I/O error occurs during channel initialization or translation
   */
  WritableByteChannel create(GcsItemId itemId, GcsWriteOptions options) throws IOException;

  /**
   * Creates the target directory or bucket (and any missing parent folders on hierarchical
   * namespace buckets) at the specified {@code gs://} URI.
   *
   * <p>Semantics follow {@link #mkdirs(GcsItemId)}. {@code path} is parsed as in {@link
   * #getFileInfo(URI)}: its path is percent-decoded, so {@code gs://bucket/a%20b/} creates the
   * directory {@code a b/}.
   *
   * <p>The default implementation parses {@code path} and calls {@link #mkdirs(GcsItemId)}.
   *
   * @param path the {@code gs://} URI of the directory or bucket to create
   * @throws IllegalArgumentException if {@code path} is not a valid {@code gs://} URI (for example,
   *     {@code gs:///} or consecutive slashes), or if it has a query or a fragment
   * @throws FileNotFoundException if creating a directory inside a bucket that does not exist
   * @throws FileAlreadyExistsException if an object already exists at a path prefix (when {@link
   *     GcsFileSystemOptions#isCreateItemsConflictCheckEnabled()} is {@code true}) or a non-empty
   *     object already exists at the flat directory marker path
   * @throws AccessDeniedException if the caller lacks required GCS permissions
   * @throws UnsupportedOperationException if this implementation does not support {@link
   *     #mkdirs(GcsItemId)}
   * @throws IOException if an I/O error occurs
   */
  default void mkdirs(URI path) throws IOException {
    mkdirs(UriUtil.getItemIdFromUri(path));
  }

  /**
   * Creates the target directory or bucket for the given {@link GcsItemId}, succeeding idempotently
   * if it already exists:
   *
   * <ul>
   *   <li><b>Root ({@link GcsItemId#ROOT})</b>: returns immediately as a no-op.
   *   <li><b>Bucket</b>: invokes {@link GcsClient#createBucket(String)} with {@link
   *       GcsCreateBucketOptions#DEFAULT} (requiring {@code storage.buckets.create}; HTTP {@code
   *       409 Conflict} on an existing bucket, including one owned by another project, is treated
   *       as success, whereas object-only IAM roles fail with {@link AccessDeniedException}).
   *   <li><b>Directory</b>: on hierarchical namespace (HNS) buckets (when {@link
   *       GcsFileSystemOptions#isHnsApiEnabled()} is {@code true} and bucket metadata lookup via
   *       {@code storage.buckets.get} succeeds; {@code 401}/{@code 403} falls back to flat),
   *       recursively creates native folders via the Storage Control API. On flat buckets, creates
   *       only the leaf 0-byte directory marker object ({@code "dir/"}); if a non-empty object
   *       already exists there, the marker can't be created and {@link FileAlreadyExistsException}
   *       is thrown. HNS buckets succeed in that case, because writing such an object also creates
   *       the native folder.
   * </ul>
   *
   * <p>When {@link GcsFileSystemOptions#isCreateItemsConflictCheckEnabled()} is {@code true},
   * performs a best-effort prefix check ({@code O(depth)} {@code storage.objects.get} lookups) for
   * conflicting files before creating the directory; this check is not atomic with respect to
   * concurrent writes, and it skips paths the caller can't read (for example, outside a Credential
   * Access Boundary or with a role that lacks {@code storage.objects.get}).
   *
   * <p>The default implementation throws {@link UnsupportedOperationException}, so that
   * implementations written against earlier versions of this interface keep compiling; {@link
   * GcsFileSystemImpl} overrides it.
   *
   * @param itemId the GCS item identifier of the directory, bucket, or root to create
   * @throws IllegalArgumentException if {@code itemId} has an empty bucket name with a non-empty
   *     object name, or if the object name starts with {@code "/"} or contains consecutive {@code
   *     "/"} characters
   * @throws FileNotFoundException if creating a directory inside a bucket that does not exist
   * @throws FileAlreadyExistsException if an object already exists at a path prefix (when conflict
   *     checking is enabled) or a non-empty object already exists at the flat directory marker path
   * @throws AccessDeniedException if the caller lacks required GCS permissions
   * @throws UnsupportedOperationException if this implementation does not support creating
   *     directories
   * @throws IOException if an I/O error occurs
   */
  default void mkdirs(GcsItemId itemId) throws IOException {
    throw new UnsupportedOperationException("mkdirs is not supported by " + getClass().getName());
  }

  /**
   * Deletes the object, directory, or bucket at the specified {@code gs://} URI.
   *
   * <p>Semantics follow {@link #delete(GcsItemId, boolean)}. {@code path} is parsed as in {@link
   * #getFileInfo(URI)}: its path is percent-decoded, so {@code gs://bucket/a%20b.txt} deletes the
   * object {@code a b.txt}.
   *
   * <p>The default implementation parses {@code path} and calls {@link #delete(GcsItemId,
   * boolean)}.
   *
   * @param path the {@code gs://} URI of the object, directory, or bucket to delete
   * @param recursive whether to recursively delete non-empty directories or bucket contents
   * @throws NullPointerException if {@code path} is {@code null}
   * @throws IllegalArgumentException if {@code path} is not a valid {@code gs://} URI (for example,
   *     {@code gs:///} or consecutive slashes), has a query or a fragment, or is the root ({@code
   *     gs:/})
   * @throws FileNotFoundException if nothing exists at {@code path}
   * @throws DirectoryNotEmptyException if {@code recursive} is {@code false} and the target is not
   *     empty
   * @throws AccessDeniedException if the caller lacks required permissions
   * @throws InterruptedIOException if interrupted (interrupt status stays set)
   * @throws UnsupportedOperationException if this implementation does not support {@link
   *     #delete(GcsItemId, boolean)}
   * @throws IOException if an I/O error occurs
   */
  default void delete(URI path, boolean recursive) throws IOException {
    delete(UriUtil.getItemIdFromUri(path), recursive);
  }

  /**
   * Deletes the GCS object, directory, or bucket identified by {@code itemId} (ignoring any input
   * content generation).
   *
   * <p>Objects are deleted with a live generation-match precondition. Non-recursive directory or
   * bucket deletes throw {@link DirectoryNotEmptyException} if non-empty; a directory whose own
   * {@code dir/} object holds data (its size is not zero) also counts as non-empty. Recursive
   * deletes remove all contained objects and subdirectories/folders (using {@link
   * GcsClient#deleteFolderRecursive} on HNS when {@link
   * GcsFileSystemOptions#isHnsRecursiveDeleteEnabled()} is {@code true}). Bucket resources
   * themselves are deleted only when {@link GcsFileSystemOptions#isBucketDeleteEnabled()} is {@code
   * true}. On flat buckets, implicit parent directories are repaired best-effort when {@link
   * GcsFileSystemOptions#isAutoRepairImplicitDirectoriesEnabled()} is {@code true}.
   *
   * <p>A recursive delete that uses {@link GcsClient#deleteFolderRecursive} blocks until the
   * long-running operation finishes or the client library stops polling it (about 5 minutes with
   * the library defaults). When polling stops, or when the calling thread is interrupted, the call
   * fails without cancelling the operation, which may still finish on the server. A delete that is
   * retried after that can throw {@link FileNotFoundException} or return normally while the earlier
   * operation is still removing the subtree.
   *
   * @throws NullPointerException if {@code itemId} is {@code null}
   * @throws IllegalArgumentException if {@code itemId} is {@link GcsItemId#ROOT} or has an empty
   *     bucket name
   * @throws FileNotFoundException if nothing exists at {@code itemId}
   * @throws DirectoryNotEmptyException if {@code recursive} is {@code false} and the target is not
   *     empty
   * @throws AccessDeniedException if the caller lacks required permissions
   * @throws InterruptedIOException if interrupted (interrupt status stays set)
   * @throws UnsupportedOperationException if this implementation does not support delete
   * @throws IOException if an I/O error occurs, or if the client library stops polling a recursive
   *     HNS folder delete before it finishes
   */
  default void delete(GcsItemId itemId, boolean recursive) throws IOException {
    throw new UnsupportedOperationException("delete is not supported by " + getClass().getName());
  }

  /**
   * Renames (moves) the file or directory at {@code src} to {@code dst} within the same bucket
   * using {@link GcsRenameOptions#DEFAULT} (exact target path; does not move into an existing
   * destination directory).
   *
   * <p>The default implementation delegates to {@link #rename(URI, URI, GcsRenameOptions)} with
   * {@link GcsRenameOptions#DEFAULT}.
   *
   * @param src the {@code gs://} URI of the existing file or directory to rename
   * @param dst the {@code gs://} URI of the target path
   * @throws NullPointerException if {@code src} or {@code dst} is {@code null}
   * @throws IllegalArgumentException if {@code src} or {@code dst} is not a valid {@code gs://} URI
   *     (for example, {@code gs:///}, consecutive slashes, query, or fragment) or {@code src} is
   *     the global root ({@code gs:/})
   * @throws UnsupportedOperationException if this implementation does not support renaming, if
   *     {@code src} and {@code dst} are in different buckets, if {@code src} is a bucket, or if
   *     renaming a directory into root ({@code gs:/})
   * @throws FileNotFoundException if {@code src} or the parent of {@code dst} does not exist, or if
   *     renaming a file to a non-existent trailing-slash path
   * @throws FileAlreadyExistsException if {@code dst} already exists as a file, directory, or
   *     bucket, except that renaming a file to itself is a no-op and renaming a directory to itself
   *     or into its own subdirectory throws {@link IOException} instead
   * @throws AccessDeniedException if the caller lacks required GCS permissions
   * @throws InterruptedIOException if the calling thread is interrupted (interrupt status stays
   *     set)
   * @throws IOException if renaming a directory to itself or its subdirectory, if {@code dst} or a
   *     directory {@code src} has a {@code "."} or {@code ".."} segment, if renaming a file into
   *     root, if the client library stops polling an HNS folder rename before it finishes, or if
   *     another I/O error occurs
   */
  default void rename(URI src, URI dst) throws IOException {
    rename(src, dst, GcsRenameOptions.DEFAULT);
  }

  /**
   * Renames (moves) the file or directory at {@code src} to {@code dst} within the same bucket.
   *
   * <p>Semantics follow {@link #rename(GcsItemId, GcsItemId, GcsRenameOptions)}. {@code src} and
   * {@code dst} are parsed as in {@link #getFileInfo(URI)}: their paths are percent-decoded, so
   * {@code gs://bucket/a%20b.txt} names the object {@code a b.txt}.
   *
   * <p>The default implementation parses {@code src} and {@code dst} and calls {@link
   * #rename(GcsItemId, GcsItemId, GcsRenameOptions)}.
   *
   * @param src the {@code gs://} URI of the existing file or directory to rename
   * @param dst the {@code gs://} URI of the target path (or an existing destination directory when
   *     {@link GcsRenameOptions#isMoveIntoExistingDirectory()} is {@code true})
   * @param options options controlling rename destination behavior
   * @throws NullPointerException if {@code src}, {@code dst}, or {@code options} is {@code null}
   * @throws IllegalArgumentException if {@code src} or {@code dst} is not a valid {@code gs://} URI
   *     (for example, {@code gs:///}, consecutive slashes, query, or fragment) or {@code src} is
   *     the global root ({@code gs:/})
   * @throws UnsupportedOperationException if this implementation does not support renaming, if
   *     {@code src} and {@code dst} are in different buckets, if {@code src} is a bucket, or if
   *     renaming a directory into root ({@code gs:/})
   * @throws FileNotFoundException if {@code src} or the parent of {@code dst} does not exist, or if
   *     renaming a file to a non-existent trailing-slash path
   * @throws FileAlreadyExistsException if {@code dst} exists as a file other than {@code src}; if
   *     {@link GcsRenameOptions#isMoveIntoExistingDirectory()} is {@code false} and {@code dst} is
   *     an existing directory or bucket; or if it is {@code true} and the resolved target {@code
   *     dst/<src-leaf-name>} exists and is not {@code src} (moving an item into its own parent
   *     directory is a no-op). In both modes, renaming a directory to itself or into its own
   *     subdirectory throws {@link IOException} instead
   * @throws AccessDeniedException if the caller lacks required GCS permissions
   * @throws InterruptedIOException if the calling thread is interrupted (interrupt status stays
   *     set)
   * @throws IOException if renaming a directory to itself or its subdirectory, if {@code dst} or a
   *     directory {@code src} has a {@code "."} or {@code ".."} segment, if the leaf name of a file
   *     {@code src} is {@code "."} or {@code ".."} and {@code dst} is an existing directory with
   *     {@link GcsRenameOptions#isMoveIntoExistingDirectory()} enabled, if renaming a file into
   *     root, if the client library stops polling an HNS folder rename before it finishes, or if
   *     another I/O error occurs
   */
  default void rename(URI src, URI dst, GcsRenameOptions options) throws IOException {
    Objects.requireNonNull(options, "options should not be null");
    rename(UriUtil.getItemIdFromUri(src), UriUtil.getItemIdFromUri(dst), options);
  }

  /**
   * Renames (moves) the file or directory identified by {@code src} to {@code dst} within the same
   * bucket using {@link GcsRenameOptions#DEFAULT} (exact target path; does not move into an
   * existing destination directory).
   *
   * <p>The default implementation delegates to {@link #rename(GcsItemId, GcsItemId,
   * GcsRenameOptions)} with {@link GcsRenameOptions#DEFAULT}.
   *
   * @param src the existing file or directory to rename; any input content generation is ignored
   * @param dst the target path; any input content generation is ignored
   * @throws NullPointerException if {@code src} or {@code dst} is {@code null}
   * @throws IllegalArgumentException if {@code src} is {@link GcsItemId#ROOT}, either non-root ID
   *     has an empty bucket name, or {@code dst} or a directory {@code src} has a leading or
   *     consecutive {@code "/"}
   * @throws UnsupportedOperationException if this implementation does not support renaming, if
   *     {@code src} and {@code dst} are in different buckets, if {@code src} is a bucket, or if
   *     renaming a directory into {@link GcsItemId#ROOT}
   * @throws FileNotFoundException if {@code src} or the parent of {@code dst} does not exist, or if
   *     renaming a file to a non-existent trailing-slash path
   * @throws FileAlreadyExistsException if {@code dst} already exists as a file, directory, or
   *     bucket, except that renaming a file to itself is a no-op and renaming a directory to itself
   *     or into its own subdirectory throws {@link IOException} instead
   * @throws AccessDeniedException if the caller lacks required GCS permissions
   * @throws InterruptedIOException if the calling thread is interrupted (interrupt status stays
   *     set)
   * @throws IOException if renaming a directory to itself or its subdirectory, if {@code dst} or a
   *     directory {@code src} has a {@code "."} or {@code ".."} segment, if renaming a file into
   *     {@link GcsItemId#ROOT}, if the client library stops polling an HNS folder rename before it
   *     finishes, or if another I/O error occurs
   */
  default void rename(GcsItemId src, GcsItemId dst) throws IOException {
    rename(src, dst, GcsRenameOptions.DEFAULT);
  }

  /**
   * Renames (moves) the file or directory identified by {@code src} to {@code dst} within the same
   * bucket (no cross-bucket copy+delete):
   *
   * <ul>
   *   <li><b>File</b>: moves via server-side {@code objects.move} with overwrite protection;
   *       retried moves whose earlier attempt already succeeded recover by verifying destination
   *       checksums (so two concurrent identical {@code src -> dst} moves of the same object may
   *       both succeed).
   *   <li><b>Existing destination directory</b>: by default ({@link
   *       GcsRenameOptions#isMoveIntoExistingDirectory()} {@code == false}), {@code dst} is treated
   *       as an exact target and renaming onto an existing directory or bucket throws {@link
   *       FileAlreadyExistsException} (renaming a file to itself is still a no-op). When {@link
   *       GcsRenameOptions#isMoveIntoExistingDirectory()} is {@code true}, resolves the target to
   *       {@code dst/<src-leaf-name>} (matching Hadoop {@code FileSystem#rename} semantics), and
   *       renaming an item into its own parent directory is a no-op.
   *   <li><b>Flat directory</b>: the objects are moved one by one; non-directory objects matching
   *       {@link GcsFileSystemOptions#getMarkerFilePattern()} move in a second phase after
   *       non-markers. The rename is not atomic, and nothing is rolled back when a move fails. A
   *       failed move does not stop the other moves of its phase: they are all attempted, and the
   *       first failure is then thrown with later failures suppressed. Marker files are not moved
   *       after such a failure. The directory is then left split between the source and the
   *       destination. Under the default exact-target mode ({@code moveIntoExistingDirectory ==
   *       false}), retrying a partially failed flat directory rename once any object has moved into
   *       {@code dst} throws {@link FileAlreadyExistsException} before moving anything else. When
   *       {@link GcsRenameOptions#isMoveIntoExistingDirectory()} is {@code true}, do not retry a
   *       partially failed flat directory rename with the same {@code (src, dst)} arguments: if
   *       {@code dst} was previously missing and any object moved into it, a retry sees {@code dst}
   *       as an existing directory and resolves the target to {@code dst/<src-leaf-name>/}, either
   *       moving the remaining objects (including markers) under {@code dst/<src-leaf-name>/} and
   *       returning normally or throwing {@link FileAlreadyExistsException} if a child named {@code
   *       <src-leaf-name>} already moved; if {@code dst} already existed and any object moved into
   *       {@code dst/<src-leaf-name>/}, a retry throws {@link FileAlreadyExistsException}.
   *   <li><b>HNS directory</b>: atomic server-side native folder rename via Storage Control when
   *       {@link GcsFileSystemOptions#isHnsApiEnabled()} is {@code true} and bucket metadata lookup
   *       ({@code storage.buckets.get}) succeeds; {@code 401}/{@code 403} falls back to flat, which
   *       moves objects individually and may leave empty source HNS folders behind.
   * </ul>
   *
   * <p>The lookups that resolve {@code src} and {@code dst} are not atomic with the move, so a
   * concurrent writer can change either path in between. Each object move is still protected by
   * preconditions: it applies only to the source generation that was looked up, and it never
   * overwrites an existing destination object.
   *
   * <p>On flat buckets, after a file or a directory has been renamed, the implicit parent directory
   * of {@code src} is repaired best-effort when {@link
   * GcsFileSystemOptions#isAutoRepairImplicitDirectoriesEnabled()} is {@code true}: if the parent
   * has no placeholder object, a 0-byte one is created, and a failure to create it is not thrown.
   *
   * <p>A {@code "."} or {@code ".."} path segment is rejected in {@code dst} and in a directory
   * {@code src}. A file {@code src} is rejected only when its leaf name is {@code "."} or {@code
   * ".."} and {@code dst} is an existing directory with {@link
   * GcsRenameOptions#isMoveIntoExistingDirectory()} enabled; other file paths with such segments
   * are renamed.
   *
   * <p>A directory rename on an HNS bucket blocks until the long-running operation finishes or the
   * client library stops polling it (about 5 minutes with the library defaults). When polling
   * stops, or when the calling thread is interrupted, the call fails without cancelling the
   * operation, which may still finish on the server. A rename that is retried after the operation
   * has finished throws {@link FileNotFoundException}, because {@code src} no longer exists.
   *
   * <p>The default implementation throws {@link UnsupportedOperationException}; {@link
   * GcsFileSystemImpl} overrides it.
   *
   * @param src the existing file or directory to rename; any input content generation is ignored
   * @param dst the target path (or an existing destination directory when {@link
   *     GcsRenameOptions#isMoveIntoExistingDirectory()} is {@code true}); any input content
   *     generation is ignored
   * @param options options controlling rename destination behavior
   * @throws NullPointerException if {@code src}, {@code dst}, or {@code options} is {@code null}
   * @throws IllegalArgumentException if {@code src} is {@link GcsItemId#ROOT}, either non-root ID
   *     has an empty bucket name, or {@code dst} or a directory {@code src} has a leading or
   *     consecutive {@code "/"}
   * @throws UnsupportedOperationException if this implementation does not support renaming, if
   *     {@code src} and {@code dst} are in different buckets, if {@code src} is a bucket, or if
   *     renaming a directory into {@link GcsItemId#ROOT}
   * @throws FileNotFoundException if {@code src} or the parent of {@code dst} does not exist, or if
   *     renaming a file to a non-existent trailing-slash path
   * @throws FileAlreadyExistsException if {@code dst} exists as a file other than {@code src}; if
   *     {@link GcsRenameOptions#isMoveIntoExistingDirectory()} is {@code false} and {@code dst} is
   *     an existing directory or bucket; or if it is {@code true} and the resolved target {@code
   *     dst/<src-leaf-name>} exists and is not {@code src} (moving an item into its own parent
   *     directory is a no-op). In both modes, renaming a directory to itself or into its own
   *     subdirectory throws {@link IOException} instead
   * @throws AccessDeniedException if the caller lacks required GCS permissions
   * @throws InterruptedIOException if the calling thread is interrupted (interrupt status stays
   *     set)
   * @throws IOException if renaming a directory to itself or its subdirectory, if {@code dst} or a
   *     directory {@code src} has a {@code "."} or {@code ".."} segment, if the leaf name of a file
   *     {@code src} is {@code "."} or {@code ".."} and {@code dst} is an existing directory with
   *     {@link GcsRenameOptions#isMoveIntoExistingDirectory()} enabled, if renaming a file into
   *     {@link GcsItemId#ROOT}, if the client library stops polling an HNS folder rename before it
   *     finishes, or if another I/O error occurs
   */
  default void rename(GcsItemId src, GcsItemId dst, GcsRenameOptions options) throws IOException {
    throw new UnsupportedOperationException("rename is not supported by " + getClass().getName());
  }
}
