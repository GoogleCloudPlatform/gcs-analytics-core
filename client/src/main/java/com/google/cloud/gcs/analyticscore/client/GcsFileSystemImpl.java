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

import static com.google.cloud.gcs.analyticscore.client.UriUtil.PATH_DELIMITER;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.common.base.Strings.isNullOrEmpty;

import com.google.auth.Credentials;
import com.google.cloud.gcs.analyticscore.client.auth.GcsCredentialsFactory;
import com.google.cloud.gcs.analyticscore.common.GcsAnalyticsCoreTelemetryConstants;
import com.google.cloud.gcs.analyticscore.common.telemetry.LoggingTelemetryOptions;
import com.google.cloud.gcs.analyticscore.common.telemetry.LoggingTelemetryReporter;
import com.google.cloud.gcs.analyticscore.common.telemetry.OpenTelemetryOptions;
import com.google.cloud.gcs.analyticscore.common.telemetry.OpenTelemetryReporter;
import com.google.cloud.gcs.analyticscore.common.telemetry.OperationListener;
import com.google.cloud.gcs.analyticscore.common.telemetry.Telemetry;
import com.google.cloud.gcs.analyticscore.common.telemetry.TelemetryOptions;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.channels.WritableByteChannel;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileAlreadyExistsException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class GcsFileSystemImpl implements GcsFileSystem {

  private static final Logger LOG = LoggerFactory.getLogger(GcsFileSystemImpl.class);

  /**
   * Using a 30-second keep-alive enables efficient thread reuse during intermittent spikes in
   * status and list requests, while ensuring rapid resource cleanup during periods of inactivity.
   */
  private static final int CACHED_EXECUTOR_KEEP_ALIVE_SECONDS = 30;

  // TODO: Determine the appropriate values for pool size and queue capacity for cached executor by
  // benchmarking.
  /** Max thread pool size for cached status executor, clamped between 16 and 128. */
  private static final int CACHED_EXECUTOR_MAX_POOL_SIZE =
      Math.max(16, Math.min(Runtime.getRuntime().availableProcessors() * 4, 128));

  /** Timeout in seconds for background thread pools to terminate when closing the file system. */
  private static final int EXECUTOR_SHUTDOWN_TIMEOUT_SECONDS = 10;

  /**
   * Sorts listed items like hadoop-connectors {@code FILE_INFO_PATH_COMPARATOR}: shorter URI
   * strings first, then in lexicographic order.
   */
  private static final Comparator<GcsFileInfo> LIST_FILE_INFO_PATH_COMPARATOR =
      Comparator.comparing(
          (GcsFileInfo fileInfo) -> fileInfo.getUri().toString(),
          Comparator.comparingInt(String::length).thenComparing(Comparator.naturalOrder()));

  private final GcsClient gcsClient;
  private final GcsFileSystemOptions fileSystemOptions;
  private final Supplier<ExecutorService> readExecutorServiceSupplier;
  private final Supplier<ExecutorService> statusExecutorServiceSupplier;
  private final Telemetry telemetry;
  private final AnalyticsCacheManager cacheManager;
  private final FlatNamespaceStrategyImpl flatStrategy;
  private final HierarchicalNamespaceStrategyImpl hnsStrategy;

  /**
   * Creates a file system whose credentials are resolved from {@code fileSystemOptions}.
   *
   * <p>Enables Basic HTTPS proxy tunneling if proxy credentials are configured; see {@link
   * GcsCredentialsFactory#enableBasicProxyTunnelingIfConfigured}. Proxy credentials are scoped per
   * transport instance.
   *
   * @param fileSystemOptions The file system options, including the authentication options.
   * @throws UncheckedIOException If credentials cannot be resolved from the authentication options.
   */
  public GcsFileSystemImpl(GcsFileSystemOptions fileSystemOptions) {
    this(() -> createCredentials(fileSystemOptions), fileSystemOptions);
  }

  /**
   * Creates a file system that uses {@code credentials} instead of resolving credentials from the
   * authentication options in {@code fileSystemOptions}.
   *
   * <p>Enables Basic HTTPS proxy tunneling if proxy credentials are configured; see {@link
   * GcsCredentialsFactory#enableBasicProxyTunnelingIfConfigured}. Proxy credentials are scoped per
   * transport instance.
   *
   * @param credentials The credentials for GCS requests.
   * @param fileSystemOptions The file system options.
   */
  public GcsFileSystemImpl(Credentials credentials, GcsFileSystemOptions fileSystemOptions) {
    this(
        Suppliers.ofInstance(checkNotNull(credentials, "credentials should not be null")),
        fileSystemOptions);
  }

  // Takes the JDK Supplier, not Guava's. javac loads the parameter types of every constructor
  // with the same number of arguments when a caller picks an overload, and some callers, such as
  // Apache Iceberg, do not have Guava on their compile classpath.
  private GcsFileSystemImpl(
      java.util.function.Supplier<Credentials> credentialsSupplier,
      GcsFileSystemOptions fileSystemOptions) {
    checkNotNull(fileSystemOptions, "fileSystemOptions should not be null");
    // Must run first. Telemetry, the project ID lookup, and token requests can open the JVM's
    // first HTTP connection.
    GcsCredentialsFactory.enableBasicProxyTunnelingIfConfigured(
        fileSystemOptions.getGcsAuthOptions());
    Credentials credentials = credentialsSupplier.get();
    this.fileSystemOptions = fileSystemOptions;
    this.readExecutorServiceSupplier = initializeReadExecutionServiceSupplier();
    this.statusExecutorServiceSupplier = initializeStatusExecutionServiceSupplier();
    this.telemetry = createTelemetry(fileSystemOptions.getAnalyticsCoreTelemetryOptions());
    GcsClient[] createdClientHolder = new GcsClient[1];
    try {
      this.cacheManager = createCacheManager(fileSystemOptions, telemetry);
      this.gcsClient =
          telemetry.measure(
              GcsAnalyticsCoreTelemetryConstants.Operation.GCS_CLIENT_CREATE.name(),
              GcsAnalyticsCoreTelemetryConstants.Metric.GCS_CLIENT_CREATE_DURATION,
              Collections.emptyMap(),
              recorder -> {
                GcsClient client =
                    new GcsClientImpl(
                        credentials,
                        fileSystemOptions.getGcsClientOptions(),
                        readExecutorServiceSupplier,
                        telemetry,
                        cacheManager.getBucketPropertiesCache(),
                        fileSystemOptions.getGcsAuthOptions());
                createdClientHolder[0] = client;
                return client;
              });
      this.flatStrategy =
          new FlatNamespaceStrategyImpl(
              this.gcsClient, this.fileSystemOptions, /* markerFilePattern= */ Optional.empty());
      this.hnsStrategy =
          new HierarchicalNamespaceStrategyImpl(this.gcsClient, this.fileSystemOptions);
    } catch (Throwable t) {
      if (createdClientHolder[0] != null) {
        try {
          createdClientHolder[0].close();
        } catch (Throwable closeThrowable) {
          if (closeThrowable != t) {
            t.addSuppressed(closeThrowable);
          }
        }
      }
      closeTelemetryQuietly(this.telemetry, t);
      throw t;
    }
  }

  private static Credentials createCredentials(GcsFileSystemOptions fileSystemOptions) {
    try {
      return GcsCredentialsFactory.createCredentials(fileSystemOptions.getGcsAuthOptions());
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to create credentials from auth options", e);
    }
  }

  @VisibleForTesting
  GcsFileSystemImpl(GcsClient gcsClient, GcsFileSystemOptions fileSystemOptions) {
    this(
        gcsClient,
        fileSystemOptions,
        createTelemetry(fileSystemOptions.getAnalyticsCoreTelemetryOptions()));
  }

  private GcsFileSystemImpl(
      GcsClient gcsClient, GcsFileSystemOptions fileSystemOptions, Telemetry telemetry) {
    this(
        gcsClient,
        fileSystemOptions,
        telemetry,
        createCacheManagerOrCloseTelemetry(fileSystemOptions, telemetry));
  }

  @VisibleForTesting
  GcsFileSystemImpl(
      GcsClient gcsClient,
      GcsFileSystemOptions fileSystemOptions,
      Telemetry telemetry,
      AnalyticsCacheManager cacheManager) {
    try {
      this.gcsClient = gcsClient;
      this.fileSystemOptions = fileSystemOptions;
      this.readExecutorServiceSupplier = initializeReadExecutionServiceSupplier();
      this.statusExecutorServiceSupplier = initializeStatusExecutionServiceSupplier();
      this.telemetry = telemetry;
      this.cacheManager = cacheManager;
      this.flatStrategy =
          new FlatNamespaceStrategyImpl(
              this.gcsClient, this.fileSystemOptions, /* markerFilePattern= */ Optional.empty());
      this.hnsStrategy =
          new HierarchicalNamespaceStrategyImpl(this.gcsClient, this.fileSystemOptions);
    } catch (Throwable t) {
      closeTelemetryQuietly(telemetry, t);
      throw t;
    }
  }

  private static AnalyticsCacheManager createCacheManagerOrCloseTelemetry(
      GcsFileSystemOptions fileSystemOptions, Telemetry telemetry) {
    try {
      return createCacheManager(fileSystemOptions, telemetry);
    } catch (Throwable t) {
      closeTelemetryQuietly(telemetry, t);
      throw t;
    }
  }

  private static void closeTelemetryQuietly(Telemetry telemetry, Throwable primary) {
    if (telemetry == null) {
      return;
    }
    try {
      telemetry.close();
    } catch (Throwable closeThrowable) {
      if (closeThrowable != primary) {
        primary.addSuppressed(closeThrowable);
      }
    }
  }

  @VisibleForTesting
  NamespaceStrategy resolveStrategy(String bucketName) throws IOException {
    checkNotNull(bucketName, "bucketName cannot be null");
    if (!fileSystemOptions.isHnsApiEnabled()) {
      return flatStrategy;
    }

    BucketProperties properties = gcsClient.getBucketProperties(bucketName);

    if (properties.isHnsEnabled()) {
      return hnsStrategy;
    }
    return flatStrategy;
  }

  @Override
  public VectoredSeekableByteChannel open(GcsFileInfo gcsFileInfo, GcsReadOptions readOptions)
      throws IOException {
    checkNotNull(gcsFileInfo, "fileInfo should not be null");
    GcsItemInfo itemInfo = checkNotNull(gcsFileInfo.getItemInfo(), "itemInfo should not be null");
    GcsItemId itemId = checkNotNull(itemInfo.getItemId(), "itemId should not be null");
    checkArgument(itemId.isGcsObject(), "Expected GCS object to be provided. But got: %s", itemId);
    return gcsClient.openReadChannel(itemInfo, readOptions);
  }

  @Override
  public VectoredSeekableByteChannel open(GcsItemId gcsItemId, GcsReadOptions readOptions)
      throws IOException {
    checkNotNull(gcsItemId, "gcsItemId should not be null");
    checkArgument(
        gcsItemId.isGcsObject(), "Expected GCS object to be provided. But got: %s", gcsItemId);
    return gcsClient.openReadChannel(gcsItemId, readOptions);
  }

  @Override
  public GcsFileInfo getFileInfo(URI path) throws IOException {
    checkNotNull(path, "path should not be null");
    GcsItemId itemId = UriUtil.getItemIdFromUri(path);
    return getFileInfo(itemId);
  }

  @Override
  public GcsFileInfo getFileInfo(GcsItemId itemId) throws IOException {
    return getFileInfoInternal(itemId, /* inferImplicitDirectories= */ true);
  }

  @Override
  public GcsFileInfo getFileInfoObject(URI path) throws IOException {
    checkNotNull(path, "path should not be null");
    return getFileInfoObject(UriUtil.getItemIdFromUri(path));
  }

  @Override
  public GcsFileInfo getFileInfoObject(GcsItemId itemId) throws IOException {
    checkNotNull(itemId, "itemId should not be null");
    checkArgument(
        itemId.isGcsObject() && itemId.resolvePathType() != PathType.DIRECTORY,
        "Expected GCS object to be provided. But got: %s",
        itemId);
    return toGcsFileInfo(gcsClient.getGcsItemInfo(itemId));
  }

  @Override
  public List<GcsFileInfo> listFileInfo(GcsItemId itemId) throws IOException {
    checkNotNull(itemId, "itemId should not be null");
    if (itemId.isRoot()) {
      // Listing the root means listing buckets, which GcsClient does not support yet.
      throw new UnsupportedOperationException("Listing the root (gs:/) is not supported");
    }
    checkArgument(
        !itemId.getBucketName().isEmpty(),
        "Expected a bucket, directory or object but got: %s",
        itemId);
    // Listing ignores content generation; strip it once so lookups and error messages omit it.
    GcsItemId targetId = UriUtil.withoutContentGeneration(itemId);
    // Checked here, before any request: a listing handed to the status executor would not see the
    // interrupt of this thread, and a finished lookup returns without checking for it.
    if (Thread.currentThread().isInterrupted()) {
      throw new InterruptedIOException(
          "Interrupted before listing " + UriUtil.getStringPath(targetId));
    }

    if (targetId.isDirectory()) {
      return toSortedFileInfos(listDirectory(targetId));
    }

    // An object wins over a directory with the same name. Fetch only the first listing page in the
    // background (or lazily, if parallel metadata lookup is disabled) while looking up the object,
    // so multi-page listings do not hold a status-pool thread past the first page.
    ExecutorService statusExecutorService = statusExecutorServiceSupplier.get();
    Future<StartedDirectoryListing> firstPageFuture =
        statusExecutorService.submit(() -> startDirectoryListing(targetId));
    boolean awaitListing = false;
    try {
      GcsItemInfo objectInfo = gcsClient.getGcsItemInfo(targetId);
      return List.of(toGcsFileInfo(objectInfo));
    } catch (FileNotFoundException ignored) {
      LOG.debug("Object '{}' not found, listing it as a directory.", targetId);
      awaitListing = true;
    } finally {
      if (!awaitListing) {
        firstPageFuture.cancel(true);
      }
    }
    StartedDirectoryListing started = getFromFuture(firstPageFuture);
    return toSortedFileInfos(started.complete(targetId));
  }

  private List<GcsItemInfo> listDirectory(GcsItemId itemId) throws IOException {
    NamespaceStrategy strategy = resolveStrategy(itemId.getBucketName());
    return strategy.listDirectory(itemId);
  }

  private StartedDirectoryListing startDirectoryListing(GcsItemId itemId) throws IOException {
    NamespaceStrategy strategy = resolveStrategy(itemId.getBucketName());
    return new StartedDirectoryListing(strategy, strategy.listDirectoryFirstPage(itemId));
  }

  private static final class StartedDirectoryListing {
    private final NamespaceStrategy strategy;
    private final GcsListPage<GcsItemInfo> firstPage;

    private StartedDirectoryListing(
        NamespaceStrategy strategy, GcsListPage<GcsItemInfo> firstPage) {
      this.strategy = strategy;
      this.firstPage = firstPage;
    }

    private List<GcsItemInfo> complete(GcsItemId itemId) throws IOException {
      return strategy.completeDirectoryListing(itemId, firstPage);
    }
  }

  private List<GcsFileInfo> toSortedFileInfos(List<GcsItemInfo> itemInfos) {
    return itemInfos.stream()
        .map(this::toGcsFileInfo)
        .sorted(LIST_FILE_INFO_PATH_COMPARATOR)
        .collect(Collectors.toUnmodifiableList());
  }

  /**
   * Retrieves file or directory metadata for the given {@link GcsItemId}.
   *
   * @param itemId the item identifier
   * @param inferImplicitDirectories if {@code false}, does not list prefix objects to infer
   *     implicit directories and instead only checks for an explicit placeholder directory object
   *     (needed for operations such as rename and delete)
   */
  @VisibleForTesting
  GcsFileInfo getFileInfoInternal(GcsItemId itemId, boolean inferImplicitDirectories)
      throws IOException {
    checkNotNull(itemId, "itemId should not be null");
    PathType pathType = itemId.resolvePathType();
    if (pathType == PathType.ROOT) {
      return GcsFileInfo.ROOT_INFO;
    }
    GcsItemInfo itemInfo = getItemInfoInternal(itemId, inferImplicitDirectories);
    if (pathType == PathType.BUCKET) {
      return createBucketFileInfo(itemInfo);
    }
    return toGcsFileInfo(itemInfo);
  }

  private GcsItemInfo getItemInfoInternal(GcsItemId itemId, boolean inferImplicitDirectories)
      throws IOException {
    checkNotNull(itemId, "itemId should not be null");
    PathType pathType = itemId.resolvePathType();

    if (pathType == PathType.ROOT) {
      return GcsItemInfo.ROOT_INFO;
    }

    if (pathType == PathType.BUCKET) {
      return gcsClient.getBucketInfo(itemId);
    }

    if (pathType == PathType.DIRECTORY) {
      return lookupDirectoryInfo(itemId, inferImplicitDirectories);
    }

    // Submit directory info in background
    ExecutorService statusExecutorService = statusExecutorServiceSupplier.get();
    Future<GcsItemInfo> directoryInfoFuture =
        statusExecutorService.submit(() -> lookupDirectoryInfo(itemId, inferImplicitDirectories));

    // Perform direct object metadata lookup
    boolean awaitDirectory = false;
    try {
      return gcsClient.getGcsItemInfo(itemId);
    } catch (FileNotFoundException ignored) {
      // Direct object not found; fall through to directory info
      LOG.debug("Item '{}' not found directly, checking for directory existence.", itemId);
      awaitDirectory = true;
    } finally {
      if (!awaitDirectory) {
        directoryInfoFuture.cancel(true);
      }
    }

    // Await directory info and return (unwraps ExecutionException to FileNotFoundException /
    // IOException)
    return getFromFuture(directoryInfoFuture);
  }

  private GcsItemInfo lookupDirectoryInfo(GcsItemId itemId, boolean inferImplicitDirectories)
      throws IOException {
    NamespaceStrategy strategy = resolveStrategy(itemId.getBucketName());
    return strategy.getDirectoryInfo(itemId, inferImplicitDirectories);
  }

  static <T> T getFromFuture(Future<T> future) throws IOException {
    try {
      return future.get();
    } catch (InterruptedException e) {
      future.cancel(true);
      Thread.currentThread().interrupt();
      throw (InterruptedIOException)
          new InterruptedIOException("Thread interrupted while waiting on future").initCause(e);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause() != null ? e.getCause() : e;
      Throwables.throwIfInstanceOf(cause, IOException.class);
      Throwables.throwIfUnchecked(cause);
      throw new IOException(cause);
    }
  }

  private GcsFileInfo createBucketFileInfo(GcsItemInfo bucketInfo) {
    return GcsFileInfo.builder()
        .setItemInfo(bucketInfo)
        .setUri(UriUtil.toUri(bucketInfo.getItemId()))
        .setAttributes(Collections.emptyMap())
        .build();
  }

  private GcsFileInfo toGcsFileInfo(GcsItemInfo gcsItemInfo) {
    return GcsFileInfo.builder()
        .setItemInfo(gcsItemInfo)
        .setUri(UriUtil.toUri(gcsItemInfo.getItemId()))
        .setAttributes(gcsItemInfo.getExtendedAttributes())
        .build();
  }

  @Override
  public GcsFileSystemOptions getFileSystemOptions() {
    return this.fileSystemOptions;
  }

  @Override
  public GcsClient getGcsClient() {
    return this.gcsClient;
  }

  @Override
  public Telemetry getTelemetry() {
    return telemetry;
  }

  @Override
  public AnalyticsCacheManager getCacheManager() {
    return cacheManager;
  }

  @VisibleForTesting
  FlatNamespaceStrategyImpl getFlatStrategy() {
    return flatStrategy;
  }

  @VisibleForTesting
  HierarchicalNamespaceStrategyImpl getHnsStrategy() {
    return hnsStrategy;
  }

  @Override
  public void close() {
    Throwable primaryThrowable = null;
    try {
      ExecutorService readExecutorService = readExecutorServiceSupplier.get();
      ExecutorService statusExecutorService = statusExecutorServiceSupplier.get();
      boolean readShutdownSucceeded = false;
      try {
        readExecutorService.shutdown();
        readShutdownSucceeded = true;
      } catch (Throwable t) {
        primaryThrowable = recordFailure(primaryThrowable, t);
      }
      boolean statusShutdownSucceeded = false;
      try {
        statusExecutorService.shutdown();
        statusShutdownSucceeded = true;
      } catch (Throwable t) {
        primaryThrowable = recordFailure(primaryThrowable, t);
      }
      boolean readShutdownNowAttempted = false;
      try {
        // Wait a total of EXECUTOR_SHUTDOWN_TIMEOUT_SECONDS for both thread pools to terminate.
        long deadline =
            System.nanoTime() + TimeUnit.SECONDS.toNanos(EXECUTOR_SHUTDOWN_TIMEOUT_SECONDS);
        // First, wait for the read executor service to terminate.
        if (readShutdownSucceeded
            && !readExecutorService.awaitTermination(
                EXECUTOR_SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
          readShutdownNowAttempted = true;
          try {
            shutdownNowAndAbortPending(readExecutorService);
          } catch (Throwable t) {
            primaryThrowable = recordFailure(primaryThrowable, t);
          }
        }
        // Then, wait for the status executor service to terminate, with the remaining time.
        if (statusShutdownSucceeded
            && !statusExecutorService.awaitTermination(
                Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)) {
          shutdownNowAndAbortPending(statusExecutorService);
        }
      } catch (InterruptedException e) {
        try {
          if (!readShutdownNowAttempted) {
            shutdownNowAndAbortPending(readExecutorService);
          }
        } catch (Throwable t) {
          primaryThrowable = recordFailure(primaryThrowable, t);
        } finally {
          try {
            shutdownNowAndAbortPending(statusExecutorService);
          } finally {
            Thread.currentThread().interrupt();
          }
        }
      }
    } catch (Throwable t) {
      primaryThrowable = recordFailure(primaryThrowable, t);
    } finally {
      try {
        cacheManager.invalidateAll();
      } catch (Throwable t) {
        primaryThrowable = recordFailure(primaryThrowable, t);
      } finally {
        try {
          gcsClient.close();
        } catch (Throwable t) {
          primaryThrowable = recordFailure(primaryThrowable, t);
        } finally {
          try {
            telemetry.close();
          } catch (Throwable t) {
            primaryThrowable = recordFailure(primaryThrowable, t);
          }
        }
      }
    }
    if (primaryThrowable != null) {
      Throwables.throwIfUnchecked(primaryThrowable);
    }
  }

  private static Throwable recordFailure(Throwable primary, Throwable next) {
    if (primary == null) {
      return next;
    }
    if (primary != next) {
      primary.addSuppressed(next);
    }
    return primary;
  }

  private static void shutdownNowAndAbortPending(ExecutorService executorService) {
    Throwable primary = null;
    for (Runnable task : executorService.shutdownNow()) {
      try {
        if (task instanceof AbortableTask) {
          ((AbortableTask) task)
              .abort(new IOException("Read cancelled because GcsFileSystem is closed"));
        } else if (task instanceof Future<?>) {
          ((Future<?>) task).cancel(false);
        }
      } catch (Throwable t) {
        primary = recordFailure(primary, t);
      }
    }
    if (primary != null) {
      Throwables.throwIfUnchecked(primary);
    }
  }

  @Override
  public WritableByteChannel create(GcsItemId itemId, GcsWriteOptions writeOptions)
      throws IOException {
    checkNotNull(itemId, "itemId should not be null");
    checkArgument(itemId.isGcsObject(), "Expected GCS object to be provided. But got: %s", itemId);

    // Delegate the actual SDK interaction and exception handling to the internal client
    return gcsClient.createWriteChannel(itemId, writeOptions);
  }

  @Override
  public void mkdirs(GcsItemId itemId) throws IOException {
    checkNotNull(itemId, "itemId should not be null");
    if (itemId.isRoot()) {
      // Root path always exists.
      return;
    }
    if (itemId.isBucket()) {
      try {
        gcsClient.createBucket(itemId.getBucketName());
      } catch (FileAlreadyExistsException e) {
        LOG.debug("Bucket {} already exists.", itemId.getBucketName(), e);
      }
      return;
    }

    UriUtil.validateDirectoryItemId(itemId);
    GcsItemId dirItemId = itemId.toDirectoryId();

    NamespaceStrategy strategy = resolveStrategy(itemId.getBucketName());

    if (fileSystemOptions.isCreateItemsConflictCheckEnabled()) {
      checkNoFilesConflictingWithDirs(dirItemId);
    }

    strategy.createDirectory(dirItemId);
  }

  @Override
  public void delete(GcsItemId itemId, boolean recursive) throws IOException {
    checkNotNull(itemId, "itemId should not be null");
    checkArgument(!itemId.isRoot(), "Cannot delete root path (%s)", UriUtil.getStringPath(itemId));
    checkArgument(!itemId.getBucketName().isEmpty(), "Bucket name must not be empty: %s", itemId);
    // Delete ignores caller-supplied content generation; strip it once so lookups and error
    // messages omit it while live lookup/listing generations still guard object deletes.
    GcsItemId targetId = UriUtil.withoutContentGeneration(itemId);
    DeleteUtil.checkNotInterrupted(targetId);

    GcsItemInfo itemInfo = getItemInfoInternal(targetId, /* inferImplicitDirectories= */ true);
    GcsItemId resolvedId = itemInfo.getItemId();
    NamespaceStrategy strategy = resolveStrategy(resolvedId.getBucketName());

    GcsItemId parentToRepair = null;
    Future<Optional<GcsItemInfo>> parentProbeFuture = null;
    if (!resolvedId.isBucket() && strategy.shouldAutoRepairImplicitDirectories()) {
      Optional<GcsItemId> parentOpt = UriUtil.getParentId(resolvedId);
      if (parentOpt.isPresent() && parentOpt.get().isGcsObject()) {
        String parentName = parentOpt.get().getObjectName().orElse("");
        if (!parentName.startsWith(PATH_DELIMITER)
            && !parentName.contains(PATH_DELIMITER + PATH_DELIMITER)
            && !UriUtil.hasDotSegment(parentName)) {
          parentToRepair = parentOpt.get();
          GcsItemId parentId = parentToRepair;
          try {
            parentProbeFuture =
                statusExecutorServiceSupplier
                    .get()
                    .submit(
                        () ->
                            lookupDirectoryInfoOptional(
                                strategy, parentId, /* inferImplicitDirectories= */ false));
          } catch (RejectedExecutionException e) {
            LOG.warn(
                "Skipping implicit parent directory repair in bucket {} because executor is shut"
                    + " down",
                parentId.getBucketName());
            LOG.debug(
                "Skipped implicit parent directory repair for {}",
                UriUtil.getStringPath(parentId),
                e);
          }
        }
      }
    }

    boolean deleted = false;
    try {
      if (itemInfo.getItemType() == GcsItemInfo.ItemType.BUCKET) {
        strategy.deleteBucketContents(resolvedId, recursive);
        if (fileSystemOptions.isBucketDeleteEnabled()) {
          DeleteUtil.checkNotInterrupted(resolvedId);
          gcsClient.deleteBucket(resolvedId);
        } else {
          LOG.info(
              "Skipping deletion of bucket {} because bucket delete is disabled",
              resolvedId.getBucketName());
        }
      } else if (itemInfo.getItemType() == GcsItemInfo.ItemType.OBJECT) {
        DeleteUtil.checkNotInterrupted(resolvedId);
        gcsClient.deleteObject(DeleteUtil.itemIdWithPositiveGeneration(itemInfo));
      } else {
        strategy.deleteDirectory(itemInfo, recursive);
      }
      deleted = true;
    } finally {
      if (!deleted && parentProbeFuture != null) {
        parentProbeFuture.cancel(true);
      }
    }

    if (parentProbeFuture != null) {
      repairImplicitDirectory(parentToRepair, parentProbeFuture);
    }
  }

  private static Optional<GcsItemInfo> lookupDirectoryInfoOptional(
      NamespaceStrategy strategy, GcsItemId dirId, boolean inferImplicitDirectories)
      throws IOException {
    try {
      return Optional.of(strategy.getDirectoryInfo(dirId, inferImplicitDirectories));
    } catch (FileNotFoundException e) {
      return Optional.empty();
    }
  }

  private void repairImplicitDirectory(
      GcsItemId parentId, Future<Optional<GcsItemInfo>> parentProbeFuture) {
    try {
      Optional<GcsItemInfo> existingParent = getFromFuture(parentProbeFuture);
      if (existingParent.isEmpty()) {
        gcsClient.createEmptyObject(parentId);
      }
    } catch (IOException | RuntimeException e) {
      // Log only the bucket at WARN (paths may be sensitive); getFromFuture already restores the
      // interrupt flag on InterruptedException, so never re-set it on SocketTimeoutException.
      String action = Thread.currentThread().isInterrupted() ? "Interrupted while" : "Failed to";
      LOG.warn(
          "{} repairing implicit parent directory in bucket {}", action, parentId.getBucketName());
      LOG.debug(
          "{} repairing implicit parent directory {}", action, UriUtil.getStringPath(parentId), e);
    }
  }

  @VisibleForTesting
  void checkNoFilesConflictingWithDirs(GcsItemId dirItemId) throws IOException {
    ExecutorService statusExecutor = statusExecutorServiceSupplier.get();
    Map<GcsItemId, Future<GcsItemInfo>> futures = new LinkedHashMap<>();
    try {
      for (String dir : getDirs(dirItemId.getObjectName().orElse(""))) {
        GcsItemId fileId =
            GcsItemId.builder().setBucketName(dirItemId.getBucketName()).setObjectName(dir).build();
        futures.put(fileId, statusExecutor.submit(() -> gcsClient.getGcsItemInfo(fileId)));
      }

      // Check results in submission order so that the shallowest conflicting file is reported.
      boolean accessDeniedLogged = false;
      for (Map.Entry<GcsItemId, Future<GcsItemInfo>> entry : futures.entrySet()) {
        try {
          GcsItemInfo fileInfo = getFromFuture(entry.getValue());
          throw GcsExceptionUtil.createFileAlreadyExistsException(
              dirItemId, fileInfo.getItemId(), "Cannot create directory because of existing file");
        } catch (FileNotFoundException ignored) {
          LOG.debug(
              "File '{}' not found, so it does not conflict with directory '{}'.",
              entry.getKey(),
              dirItemId);
        } catch (AccessDeniedException e) {
          // The check is best-effort: a path outside a Credential Access Boundary or a role without
          // storage.objects.get can't be read, and creating the directory still enforces write
          // permission on the target.
          if (!accessDeniedLogged) {
            // Log only the bucket at WARN: object names may contain sensitive data.
            LOG.warn(
                "Skipping the mkdirs conflict check for paths the caller cannot read in bucket {}",
                dirItemId.getBucketName());
            accessDeniedLogged = true;
          }
          LOG.debug("Conflict check access denied for '{}'", entry.getKey(), e);
        }
      }
    } finally {
      for (Future<GcsItemInfo> future : futures.values()) {
        future.cancel(true);
      }
    }
  }

  /**
   * For objects whose name looks like a path (e.g. {@code "a/b/c"} or {@code "a/b/c/"}), returns
   * all parent/intermediate directory paths.
   *
   * <p>For example:
   *
   * <ul>
   *   <li>a/b/c => returns: ["a", "a/b"]
   *   <li>a/b/c/ => returns: ["a", "a/b", "a/b/c"]
   *   <li>a => returns: []
   * </ul>
   *
   * @param objectName Name of an object.
   * @return List of subdirectory like paths.
   */
  @VisibleForTesting
  static ImmutableList<String> getDirs(String objectName) {
    if (isNullOrEmpty(objectName)) {
      return ImmutableList.of();
    }
    ImmutableList.Builder<String> dirs = ImmutableList.builder();
    int index = 0;
    while ((index = objectName.indexOf(PATH_DELIMITER, index)) >= 0) {
      String dir = objectName.substring(0, index);
      if (!dir.isEmpty()) {
        dirs.add(dir);
      }
      index += PATH_DELIMITER.length();
    }
    return dirs.build();
  }

  @VisibleForTesting
  static Telemetry createTelemetry(TelemetryOptions telemetryOptions) {
    List<OperationListener> listeners = new ArrayList<>();
    try {
      telemetryOptions
          .getLoggingTelemetryOptions()
          .filter(LoggingTelemetryOptions::isEnabled)
          .ifPresent(options -> listeners.add(new LoggingTelemetryReporter(options)));
      telemetryOptions
          .getOpenTelemetryOptions()
          .filter(OpenTelemetryOptions::isEnabled)
          .ifPresent(options -> listeners.add(new OpenTelemetryReporter(options)));
      telemetryOptions
          .getCustomTelemetryOptions()
          .ifPresent(options -> listeners.addAll(options.getOperationListeners()));
      return new Telemetry(listeners);
    } catch (Throwable t) {
      for (OperationListener listener : listeners) {
        try {
          listener.close();
        } catch (Throwable closeThrowable) {
          if (closeThrowable != t) {
            t.addSuppressed(closeThrowable);
          }
        }
      }
      throw t;
    }
  }

  private static AnalyticsCacheManager createCacheManager(
      GcsFileSystemOptions fileSystemOptions, Telemetry telemetry) {
    return new AnalyticsCacheManager(
        fileSystemOptions.getGcsCacheOptions(),
        fileSystemOptions.getGcsPrefetchOptions(),
        telemetry);
  }

  @VisibleForTesting
  Supplier<ExecutorService> initializeReadExecutionServiceSupplier() {
    return Suppliers.memoize(
        () ->
            new ThreadPoolExecutor(
                fileSystemOptions.getReadThreadCount(),
                fileSystemOptions.getReadThreadCount(),
                0L,
                TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<Runnable>(),
                new ThreadFactoryBuilder()
                    .setNameFormat("gcs-filesystem-range-pool-%d")
                    .setDaemon(true)
                    .build()));
  }

  @VisibleForTesting
  Supplier<ExecutorService> initializeStatusExecutionServiceSupplier() {
    return Suppliers.memoize(
        () -> {
          if (fileSystemOptions.isMetadataLookupParallelEnabled()) {
            return createCachedExecutor();
          }
          return new LazyExecutorService();
        });
  }

  private static ExecutorService createCachedExecutor() {

    // Setting corePoolSize equal to maxPoolSize combined with allowCoreThreadTimeOut ensures that
    // incoming tasks immediately spawn new threads up to CACHED_EXECUTOR_MAX_POOL_SIZE before
    // tasks are queued in the LinkedBlockingQueue, while allowing all idle threads to terminate
    // after 30 seconds of inactivity.
    // An unbounded queue is used so that new tasks are not rejected due to queue capacity.
    ThreadPoolExecutor service =
        new ThreadPoolExecutor(
            /* corePoolSize= */ CACHED_EXECUTOR_MAX_POOL_SIZE,
            /* maximumPoolSize= */ CACHED_EXECUTOR_MAX_POOL_SIZE,
            /* keepAliveTime= */ CACHED_EXECUTOR_KEEP_ALIVE_SECONDS,
            TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(),
            new ThreadFactoryBuilder()
                .setNameFormat("gcs-filesystem-cached-pool-%d")
                .setDaemon(true)
                .build());
    // allowCoreThreadTimeOut needs to be enabled for cases where the encapsulating class does not
    // properly shut down the executor, preventing thread leaks.
    service.allowCoreThreadTimeOut(true);
    return service;
  }
}
