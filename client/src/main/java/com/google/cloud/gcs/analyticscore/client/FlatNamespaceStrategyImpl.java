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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

final class FlatNamespaceStrategyImpl implements NamespaceStrategy {

  /**
   * The fields that a rename lists for each object: the name, the generation that the move is
   * conditioned on, and the checksums that {@link RenameUtil#moveObjectWithRetryRecovery} compares.
   * Package-private so that tests can list objects exactly as a rename does.
   */
  static final GcsListOptions RENAME_LIST_OPTIONS =
      GcsListOptions.LIST_RECURSIVE.toBuilder()
          .setFields(
              GcsListOptions.ListField.NAME,
              GcsListOptions.ListField.GENERATION,
              GcsListOptions.ListField.CRC32C,
              GcsListOptions.ListField.MD5HASH)
          .build();

  private static final Comparator<MovePair> MOVE_PAIR_COMPARATOR =
      Comparator.comparing(
          pair -> pair.srcItemInfo.getItemId().getObjectName().orElse(""),
          (a, b) ->
              a.length() == b.length() ? a.compareTo(b) : Integer.compare(a.length(), b.length()));

  private final GcsClient gcsClient;
  private final GcsFileSystemOptions fileSystemOptions;
  private final Optional<Pattern> markerFilePattern;

  /**
   * Creates a strategy for flat-namespace buckets.
   *
   * @param gcsClient the client that sends the requests
   * @param fileSystemOptions the options of the file system. Its client options set the maximum
   *     number of threads that send the requests of one batch operation, such as the object moves
   *     of {@link #renameDirectory}
   * @param markerFilePattern the pattern of the marker files (for example {@code _SUCCESS}) that
   *     {@link #renameDirectory} moves last, or empty to move all objects in one phase. It is
   *     matched with {@link java.util.regex.Matcher#matches()} against the path of each
   *     non-directory object relative to the renamed directory, so a pattern for a file name must
   *     also allow parent directories, for example {@code ^(.+/)?_SUCCESS$}
   */
  FlatNamespaceStrategyImpl(
      GcsClient gcsClient,
      GcsFileSystemOptions fileSystemOptions,
      Optional<Pattern> markerFilePattern) {
    this.gcsClient = checkNotNull(gcsClient, "gcsClient must not be null");
    this.fileSystemOptions = checkNotNull(fileSystemOptions, "fileSystemOptions must not be null");
    this.markerFilePattern = checkNotNull(markerFilePattern, "markerFilePattern must not be null");
  }

  @Override
  public void createDirectory(GcsItemId id) throws IOException {
    UriUtil.validateDirectoryItemId(id);
    GcsItemId dirItemId = id.toDirectoryId();
    try {
      // Succeeds if a 0-byte marker already exists.
      gcsClient.createEmptyObject(dirItemId);
    } catch (FileAlreadyExistsException e) {
      // A non-empty object occupies "dir/", so the 0-byte marker can't be created. On HNS, writing
      // "dir/" also creates the native folder, so only flat buckets hit this; fail as
      // hadoop-connectors does.
      throw GcsExceptionUtil.createFileAlreadyExistsException(
          dirItemId, "A non-empty object already exists at the directory marker path", e);
    }
  }

  /**
   * Resolves directory metadata in a flat namespace bucket by listing the first object under the
   * directory prefix (e.g. {@code dir/}).
   *
   * <ul>
   *   <li>If the first listed object is the placeholder object itself ({@code dir/}), its real
   *       metadata (including generation) is returned.
   *   <li>If the first listed object is a child (e.g. {@code dir/obj.txt}), an inferred directory
   *       for {@code dir/} is returned (no generation, zero timestamps).
   * </ul>
   */
  @Override
  public GcsItemInfo getDirectoryInfo(GcsItemId id, boolean inferImplicitDirectories)
      throws IOException {
    checkNotNull(id, "Item ID must not be null.");
    GcsItemId dirId = id.toDirectoryId();
    if (!inferImplicitDirectories) {
      // Do not list for implicit directories; only check for an explicit placeholder object.
      try {
        return gcsClient.getGcsItemInfo(dirId);
      } catch (FileNotFoundException e) {
        if (id.equals(dirId)) {
          throw e;
        }
        throw GcsExceptionUtil.createFileNotFoundException(id);
      }
    }
    // Returns the placeholder object "dir/" (if present) or the first child object under "dir/".
    Optional<GcsItemInfo> firstObject = gcsClient.listFirstObjectWithPrefix(dirId);
    if (firstObject.isEmpty()) {
      throw GcsExceptionUtil.createFileNotFoundException(id);
    }
    GcsItemInfo firstItemInfo = firstObject.get();
    // The placeholder object "dir/" sorts first under its own prefix, so if it exists it is listed.
    if (firstItemInfo.getItemId().getObjectName().equals(dirId.getObjectName())) {
      return firstItemInfo;
    }
    return GcsItemInfo.createInferredDirectory(dirId);
  }

  /**
   * Lists the directory with {@link GcsListOptions#LIST_DIRECTORY}. The directory exists if a page
   * returns a child or the directory's own placeholder object ({@code dir/}).
   */
  @Override
  public GcsListPage<GcsItemInfo> listDirectoryFirstPage(GcsItemId id) throws IOException {
    checkNotNull(id, "Item ID must not be null.");
    return DirectoryListing.listFirstPage(gcsClient, id, GcsListOptions.LIST_DIRECTORY);
  }

  @Override
  public List<GcsItemInfo> completeDirectoryListing(
      GcsItemId id, GcsListPage<GcsItemInfo> firstPage) throws IOException {
    checkNotNull(id, "Item ID must not be null.");
    DirectoryListing listing =
        DirectoryListing.listFromFirstPage(gcsClient, id, GcsListOptions.LIST_DIRECTORY, firstPage);
    if (!listing.isDirectoryFound() && id.isGcsObject()) {
      throw GcsExceptionUtil.createFileNotFoundException(id);
    }
    return listing.getChildren();
  }

  @Override
  public boolean shouldAutoRepairImplicitDirectories() {
    return fileSystemOptions.isAutoRepairImplicitDirectoriesEnabled();
  }

  @Override
  public void deleteDirectory(GcsItemInfo dirInfo, boolean recursive) throws IOException {
    checkNotNull(dirInfo, "dirInfo must not be null");
    GcsItemId dirId = dirInfo.getItemId().toDirectoryId();
    checkArgument(dirId.isGcsObject(), "Expected a directory itemId, but got: %s", dirId);
    if (!recursive) {
      // A "dir/" object that holds data is not an empty directory marker: refuse to delete it, as
      // HierarchicalNamespaceStrategyImpl does. Checked first because it needs no request.
      if (dirInfo.getSize() != 0L) {
        throw new DirectoryNotEmptyException(UriUtil.getStringPath(dirId));
      }
      if (!DeleteUtil.isPrefixEmpty(gcsClient, dirId, GcsListOptions.EMPTINESS_CHECK_FLAT)) {
        throw new DirectoryNotEmptyException(UriUtil.getStringPath(dirId));
      }
      if (dirInfo.getItemType() != GcsItemInfo.ItemType.INFERRED_DIRECTORY) {
        DeleteUtil.checkNotInterrupted(dirId);
        gcsClient.deleteObject(DeleteUtil.itemIdWithPositiveGeneration(dirInfo));
      }
      return;
    }

    GcsItemId initialSelfPlaceholder =
        dirInfo.getItemType() == GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY
            ? DeleteUtil.itemIdWithPositiveGeneration(dirInfo)
            : null;
    deleteFlatSubtree(dirId, initialSelfPlaceholder);
  }

  @Override
  public void deleteBucketContents(GcsItemId bucketId, boolean recursive) throws IOException {
    checkNotNull(bucketId, "bucketId must not be null");
    checkArgument(bucketId.isBucket(), "Expected a bucket itemId, but got: %s", bucketId);
    if (!recursive) {
      if (!DeleteUtil.isPrefixEmpty(gcsClient, bucketId, GcsListOptions.EMPTINESS_CHECK_FLAT)) {
        throw new DirectoryNotEmptyException(UriUtil.getStringPath(bucketId));
      }
      return;
    }
    deleteFlatSubtree(bucketId, /* initialSelfPlaceholder= */ null);
  }

  private void deleteFlatSubtree(GcsItemId prefixId, @Nullable GcsItemId initialSelfPlaceholder)
      throws IOException {
    GcsItemId selfPlaceholder = initialSelfPlaceholder;
    GcsClientOptions clientOptions = fileSystemOptions.getGcsClientOptions();
    DeleteUtil.DeleteRetryBudget retryBudget = new DeleteUtil.DeleteRetryBudget();
    try (BatchExecutor batchExecutor = new BatchExecutor(clientOptions.getBatchThreads())) {
      List<GcsItemId> nestedDirPlaceholders = new ArrayList<>();
      GcsListOptions listOptions = DeleteUtil.DELETE_LIST_OPTIONS;
      while (true) {
        DeleteUtil.checkNotInterrupted(prefixId);
        GcsListPage<GcsItemInfo> page = gcsClient.listObjectsPage(prefixId, listOptions);
        if (page.getPrefixObject().isPresent()) {
          selfPlaceholder = DeleteUtil.itemIdWithPositiveGeneration(page.getPrefixObject().get());
        }
        List<GcsItemId> fileIds = new ArrayList<>();
        for (GcsItemInfo item : page.getItems()) {
          GcsItemId targetId = DeleteUtil.itemIdWithPositiveGeneration(item);
          (targetId.isDirectory() ? nestedDirPlaceholders : fileIds).add(targetId);
        }
        DeleteUtil.queueObjectDeletes(
            gcsClient, clientOptions, batchExecutor, prefixId, fileIds, retryBudget);
        if (!page.hasNextPage()) {
          break;
        }
        listOptions =
            DeleteUtil.DELETE_LIST_OPTIONS.toBuilder()
                .setPageToken(page.getNextPageToken().orElseThrow())
                .build();
      }
      batchExecutor.awaitRequestsCompletion();

      for (List<GcsItemId> level : DeleteUtil.groupByDepthDescending(nestedDirPlaceholders)) {
        DeleteUtil.checkNotInterrupted(prefixId);
        DeleteUtil.queueObjectDeletes(
            gcsClient, clientOptions, batchExecutor, prefixId, level, retryBudget);
        batchExecutor.awaitRequestsCompletion();
      }
    }

    if (selfPlaceholder != null) {
      DeleteUtil.checkNotInterrupted(prefixId);
      gcsClient.deleteObject(selfPlaceholder);
    }
  }

  @Override
  public void renameDirectory(GcsItemId srcDirId, GcsItemId dstDirId) throws IOException {
    RenameUtil.NormalizedDirectoryRename rename =
        RenameUtil.validateAndNormalizeDirectoryRename(srcDirId, dstDirId);
    GcsItemId normalizedSrcDir = rename.getSrcDirId();
    GcsItemId normalizedDstDir = rename.getDstDirId();

    ListedSubtree subtree = listSubtreeForRename(normalizedSrcDir);

    List<MovePair> nonMarkerMoves = new ArrayList<>();
    List<MovePair> markerMoves = new ArrayList<>();
    partitionAndValidateMoves(
        normalizedSrcDir,
        normalizedDstDir,
        subtree.selfPlaceholder,
        subtree.children,
        nonMarkerMoves,
        markerMoves);

    if (nonMarkerMoves.isEmpty() && markerMoves.isEmpty()) {
      throw GcsExceptionUtil.createFileNotFoundException(normalizedSrcDir);
    }

    nonMarkerMoves.sort(MOVE_PAIR_COMPARATOR);
    markerMoves.sort(MOVE_PAIR_COMPARATOR);

    try (BatchExecutor batchExecutor =
        new BatchExecutor(fileSystemOptions.getGcsClientOptions().getBatchThreads())) {
      executeMovePhase(batchExecutor, nonMarkerMoves);
      executeMovePhase(batchExecutor, markerMoves);
    }
  }

  /**
   * Lists every object under {@code normalizedSrcDir}, page by page, and the directory's own
   * placeholder object if it has one.
   */
  private ListedSubtree listSubtreeForRename(GcsItemId normalizedSrcDir) throws IOException {
    GcsItemInfo selfPlaceholder = null;
    List<GcsItemInfo> children = new ArrayList<>();
    GcsListOptions listOptions = RENAME_LIST_OPTIONS;
    while (true) {
      if (Thread.currentThread().isInterrupted()) {
        throw new InterruptedIOException(
            String.format(
                "Interrupted while listing directory '%s' for rename",
                UriUtil.getStringPath(normalizedSrcDir)));
      }
      GcsListPage<GcsItemInfo> page = gcsClient.listObjectsPage(normalizedSrcDir, listOptions);
      if (selfPlaceholder == null && page.getPrefixObject().isPresent()) {
        selfPlaceholder = page.getPrefixObject().get();
      }
      children.addAll(page.getItems());
      if (!page.hasNextPage()) {
        break;
      }
      listOptions =
          RENAME_LIST_OPTIONS.toBuilder()
              .setPageToken(page.getNextPageToken().orElseThrow())
              .build();
    }
    return new ListedSubtree(selfPlaceholder, children);
  }

  private void partitionAndValidateMoves(
      GcsItemId normalizedSrcDir,
      GcsItemId normalizedDstDir,
      GcsItemInfo selfPlaceholder,
      List<GcsItemInfo> listedChildren,
      List<MovePair> nonMarkerMoves,
      List<MovePair> markerMoves)
      throws IOException {
    String srcPrefix = normalizedSrcDir.getObjectName().get();

    boolean selfPlaceholderAdded = false;
    if (selfPlaceholder != null) {
      nonMarkerMoves.add(new MovePair(selfPlaceholder, normalizedDstDir));
      selfPlaceholderAdded = true;
    }

    for (GcsItemInfo child : listedChildren) {
      String srcObjectName = child.getItemId().getObjectName().orElse(null);
      if (srcObjectName == null || !srcObjectName.startsWith(srcPrefix)) {
        throw new IOException(
            String.format(
                "Refusing to rename '%s': object name '%s' is outside source '%s'",
                UriUtil.getStringPath(child.getItemId()),
                srcObjectName,
                UriUtil.getStringPath(normalizedSrcDir)));
      }
      if (srcObjectName.equals(srcPrefix)) {
        if (!selfPlaceholderAdded) {
          nonMarkerMoves.add(new MovePair(child, normalizedDstDir));
          selfPlaceholderAdded = true;
        }
        continue;
      }
      String relativePath = srcObjectName.substring(srcPrefix.length());
      GcsItemId dstChildId =
          RenameUtil.resolveChildId(
              normalizedDstDir, relativePath, child.getItemId(), child.getItemId().isDirectory());
      MovePair movePair = new MovePair(child, dstChildId);
      if (markerFilePattern.isPresent()
          && !child.getItemId().isDirectory()
          && markerFilePattern.get().matcher(relativePath).matches()) {
        markerMoves.add(movePair);
      } else {
        nonMarkerMoves.add(movePair);
      }
    }
  }

  /**
   * Moves the objects of one phase and waits for all of them. As in hadoop-connectors, a failed
   * move does not stop the other moves of the phase: every move is attempted, and the first failure
   * is then thrown with later failures suppressed.
   */
  private void executeMovePhase(BatchExecutor batchExecutor, List<MovePair> moves)
      throws IOException {
    if (moves.isEmpty()) {
      return;
    }
    for (MovePair pair : moves) {
      if (Thread.currentThread().isInterrupted()) {
        throw new InterruptedIOException(
            "Interrupted while queuing rename move for "
                + UriUtil.getStringPath(pair.srcItemInfo.getItemId()));
      }
      batchExecutor.queue(
          () -> {
            RenameUtil.moveObjectWithRetryRecovery(gcsClient, pair.srcItemInfo, pair.dstItemId);
            return null;
          },
          null);
    }
    batchExecutor.awaitRequestsCompletion();
  }

  /** The objects listed under a directory, and the directory's own placeholder object if any. */
  private static final class ListedSubtree {
    @Nullable private final GcsItemInfo selfPlaceholder;
    private final List<GcsItemInfo> children;

    private ListedSubtree(@Nullable GcsItemInfo selfPlaceholder, List<GcsItemInfo> children) {
      this.selfPlaceholder = selfPlaceholder;
      this.children = children;
    }
  }

  private static final class MovePair {
    private final GcsItemInfo srcItemInfo;
    private final GcsItemId dstItemId;

    private MovePair(GcsItemInfo srcItemInfo, GcsItemId dstItemId) {
      this.srcItemInfo = srcItemInfo;
      this.dstItemId = dstItemId;
    }
  }
}
