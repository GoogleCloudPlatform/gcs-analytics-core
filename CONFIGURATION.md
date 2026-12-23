# Configuration

This document outlines the key configuration properties for the GCS Analytics Core library.

## Configuration Properties

All configuration properties can be prefixed with a common string, e.g., `gcs.`. This prefix is not included in the tables below.

### General GCS Client Options

These properties govern the core connections, identity, and access parameters between your compute environment and Google Cloud Storage.

| Property | Description | Default Value |
| :--- | :--- | :--- |
| `client-lib-token` | Client library token. | - |
| `service.host` | The GCS service host. | - |
| `universe-domain` | The Google Cloud universe domain to send GCS requests to, such as a Trusted Partner Cloud domain. When unset, the `GOOGLE_CLOUD_UNIVERSE_DOMAIN` environment variable is used. Credentials must belong to the same universe. | `googleapis.com` |
| `user-agent` | The user agent string. | - |
| `project-id` | The Google Cloud project ID for the GCS client. | - |
| `user-project` | Default [user project](#user-project) ID for request quota and Requester Pays billing on supported operations. | - |
| `decryption-key` | Decryption key for the object. | - |
| `kms-key-name` | Name of the Cloud KMS key that encrypts the objects that the library writes. | - |
| `encryption-key` | Customer-supplied encryption key (a Base64-encoded AES-256 key) that encrypts the objects that the library writes. To read these objects over `HTTP` or `GRPC`, set the same key as `decryption-key` (`decryption-key` is not applied when `client.protocol` is `BIDI`). Treat it as a secret. | - |
| `client.protocol` | Transport protocol for the GCS client. Supported values: `HTTP`, `GRPC`, `BIDI` (gRPC with bidi streaming reads; required for `channel.write.bidi.enabled`). | `HTTP` |

#### User project

`user-project` sets the client's default quota project and overrides any quota project in your credentials. To override the default for a read or write channel, set the user project in `GcsReadOptions` or `GcsWriteOptions`.

When you set both the client and channel projects, the transport determines what the client sends:

* **gRPC:** Supported calls, including `BIDI` reads and regular writes, send only the channel project in `x-goog-user-project`.
* **HTTP:** Supported calls send the channel project in the `userProject` query parameter and the client project in the `x-goog-user-project` header. The `userProject` query parameter takes precedence, while the client project is still sent in the header, so the caller can need `serviceusage.services.use` on both projects.

Client-level operations (listings, standalone metadata lookups, bucket creation and deletion, object moves, and object deletes) use only the client `user-project`. A user project set only on `GcsReadOptions` or `GcsWriteOptions` applies only to those channels (and to default-option `createEmptyObject(GcsItemId)` writes). When `user-project` is set, each HTTP batch delete subrequest carries `userProject`, while the outer batch request omits the `x-goog-user-project` header.

**SDK limitations:** With `GRPC` or `BIDI`, `google-cloud-storage` 2.69.0 omits the configured user project for object moves (`moveBlob`) and appendable uploads (`blobAppendableUpload`). This also affects empty objects in Rapid buckets. Even with `client.protocol=HTTP`, the library creates a gRPC client on demand for these appendable uploads.

**Permissions:** You need `serviceusage.services.use` on the user project. Without it, requests can fail with `403` even if the bucket doesn't use Requester Pays. The library needs `storage.buckets.get` to detect hierarchical namespaces and Rapid storage. If that lookup returns `401` or `403`, the library logs a warning and treats the bucket as flat and non-Rapid. It caches this result for up to 10 minutes.

### Authentication Options

These properties configure standard Google Cloud authentication, OAuth2 token renewal, static service account impersonation, Credential Access Boundaries, and the HTTP proxy and timeouts.

> [!WARNING]
> `analytics-core.auth.client-secret`, `analytics-core.auth.refresh-token`, and `analytics-core.auth.proxy.password` are secrets. Supply them through a secret store appropriate to your deployment, such as the Hadoop credential provider or a Spark secret, rather than committing them to a properties file.

| Property | Description | Default Value |
| :--- | :--- | :--- |
| `analytics-core.auth.type` | Google Cloud authentication type. Supported values: `APPLICATION_DEFAULT`, `COMPUTE_ENGINE`, `SERVICE_ACCOUNT_JSON_KEYFILE`, `WORKLOAD_IDENTITY_FEDERATION`, `USER_CREDENTIALS`, `UNAUTHENTICATED`. When not set, attempts `APPLICATION_DEFAULT` and falls back to `UNAUTHENTICATED` if unavailable, unless `analytics-core.auth.impersonation-service-account`, `analytics-core.auth.token-server-uri`, or `analytics-core.auth.credential-access-boundary` is set. Must be set when using the keyfile, Workload Identity Federation, or user credential properties below; once set, properties of other authentication types are ignored. | - |
| `analytics-core.auth.service-account-json-keyfile` | Path to a Service Account JSON keyfile. Required when `analytics-core.auth.type` is `SERVICE_ACCOUNT_JSON_KEYFILE`. | - |
| `analytics-core.auth.workload-identity-federation.credential-config-file` | Path to a Workload Identity Federation credential configuration JSON file. Required when `analytics-core.auth.type` is `WORKLOAD_IDENTITY_FEDERATION`. | - |
| `analytics-core.auth.client-id` | OAuth2 client ID. Required when `analytics-core.auth.type` is `USER_CREDENTIALS`. | - |
| `analytics-core.auth.client-secret` | OAuth2 client secret. Required when `analytics-core.auth.type` is `USER_CREDENTIALS`. | - |
| `analytics-core.auth.refresh-token` | OAuth2 refresh token. Required when `analytics-core.auth.type` is `USER_CREDENTIALS`. | - |
| `analytics-core.auth.impersonation-service-account` | Service account email to impersonate via static service account impersonation. Cannot be used when `analytics-core.auth.type` is `UNAUTHENTICATED`. | - |
| `analytics-core.auth.token-server-uri` | Custom token server URI used to refresh OAuth2 access tokens. Applies to `SERVICE_ACCOUNT_JSON_KEYFILE`, `USER_CREDENTIALS`, and `APPLICATION_DEFAULT` when it resolves to one of those credentials; token requests then use the JVM's default trust store instead of the bundled Google trust store. Ignored for other authentication types. | - |
| `analytics-core.auth.credential-access-boundary` | Credential Access Boundary, as JSON, that limits which Cloud Storage buckets and objects the credentials can access. When impersonation is set, the boundary limits the impersonated service account. Cannot be used when `analytics-core.auth.type` is `UNAUTHENTICATED`. See [Credential Access Boundaries](#credential-access-boundaries). | - |
| `analytics-core.auth.proxy.address` | HTTP proxy address of the form `[http://]hostname:port`. Used for authentication requests and, when `client.protocol` is `HTTP` (the default), for GCS requests. The `https://` scheme is rejected; existing configurations using `https://` must switch to `http://hostname:port` or `hostname:port` (the connection to the proxy itself has always used plain HTTP). Requests to `https://` endpoints (the default GCS and OAuth2 endpoints) are tunneled through the proxy with end-to-end TLS, whereas requests to `http://` target endpoints are sent unencrypted. gRPC requests (`client.protocol` `GRPC` or `BIDI`, and folder requests on hierarchical namespace buckets) use the JVM proxy settings instead. | - |
| `analytics-core.auth.proxy.username` | Username for the HTTP proxy. Must be set together with `analytics-core.auth.proxy.password` and requires `analytics-core.auth.proxy.address`. Proxy credentials apply only to the HTTP transports of the file system that configured them. See [Proxy username and password](#proxy-username-and-password). | - |
| `analytics-core.auth.proxy.password` | Password for the HTTP proxy. Must be set together with `analytics-core.auth.proxy.username` and requires `analytics-core.auth.proxy.address`. | - |
| `analytics-core.auth.http.connect-timeout-ms` | Connect timeout, in milliseconds, for GCS requests when `client.protocol` is `HTTP`. Does not apply to authentication requests or gRPC requests. `0` means no timeout. | `5000` |
| `analytics-core.auth.http.read-timeout-ms` | Socket read timeout, in milliseconds, for GCS requests when `client.protocol` is `HTTP`. Does not apply to authentication requests or gRPC requests. `0` means no timeout. | `5000` |

#### Proxy username and password

* **Credentials are sent unencrypted to the proxy.** The proxy username and password are sent with HTTP Basic authentication over the plain-HTTP connection to the proxy. Use them only when the network path between the client and the proxy is trusted.
* **Scoped per file system.** The proxy username and password apply only to the HTTP transports of the file system that configured them, without modifying the JVM-wide default `Authenticator`. Multiple file systems in the same JVM can use distinct proxy logins, and a file system configured with only `analytics-core.auth.proxy.address` does not reuse another file system's proxy credentials (falling back only to any JVM-wide default `Authenticator` installed by the host application). Note that setting the `com.google.api.client.should_use_proxy` system property causes `NetHttpTransport` to delegate to `NetHttpTransport.defaultProxy()`, overriding `analytics-core.auth.proxy.address` as well as per-transport proxy credentials. gRPC requests (`client.protocol` `GRPC` or `BIDI`, and folder operations on hierarchical namespace buckets) use the JVM proxy settings and do not receive `analytics-core.auth.proxy.username` or `analytics-core.auth.proxy.password`; if those requests traverse an authenticating proxy, the application must configure a JVM-wide `Authenticator`.
* **An extra JVM flag when other code connects first.** By default, Java blocks Basic authentication when tunneling HTTPS connections through an HTTP proxy. Java checks this setting only once, when the JVM opens its first HTTP connection. If Spark, Hadoop, or other code opens an HTTP connection before you create the file system, start the JVM with the `-Djdk.http.auth.tunneling.disabledSchemes=` flag. In Spark, add the flag to the `spark.driver.extraJavaOptions` and `spark.executor.extraJavaOptions` properties. Without the flag, proxy requests fail with an HTTP `407 Proxy Authentication Required` status code and an `Unable to tunnel through proxy` error.

#### Credential Access Boundaries

A [Credential Access Boundary](https://cloud.google.com/iam/docs/downscoping-short-lived-credentials) limits the credentials to the Cloud Storage buckets and objects that you list, even when the credentials can access more. The library exchanges each access token for a downscoped token at the Security Token Service, so a request succeeds only when both the credentials and the boundary allow it.

The value uses the JSON format from the Cloud IAM documentation and can have up to 9 rules (Cloud IAM allows 10, but the Google Auth Library for Java rejects a tenth rule). The following boundary allows reading and listing the objects whose names start with `eu/` in `example-bucket`:

```json
{
  "accessBoundary": {
    "accessBoundaryRules": [
      {
        "availableResource": "//storage.googleapis.com/projects/_/buckets/example-bucket",
        "availablePermissions": ["inRole:roles/storage.objectViewer"],
        "availabilityCondition": {
          "expression": "resource.name.startsWith('projects/_/buckets/example-bucket/objects/eu/') || api.getAttribute('storage.googleapis.com/objectListPrefix', '').startsWith('eu/')"
        }
      }
    ]
  }
}
```

* The library rejects a boundary that isn't strict JSON, such as one with comments, that misspells or repeats a field, that sets a field to `null`, or that leaves a resource, permission, or expression blank, so that a mistake fails instead of widening access. To leave out an optional field, such as `availabilityCondition`, omit it.
* Enable the IAM API and the Security Token Service API. The credentials still need IAM roles that grant the permissions, because a boundary only removes access.
* A condition on object names must also allow the list prefix, as the example does, or directory lookups fail. On buckets with hierarchical namespace, also allow the folder names, such as `projects/_/buckets/example-bucket/folders/eu/`.
* The library reads bucket metadata to detect hierarchical namespace and Rapid buckets, which needs `storage.buckets.get`. `roles/storage.objectViewer` doesn't include this permission, and a condition on object names blocks it. Without a rule that allows it, the library treats the bucket as a flat bucket that isn't Rapid: on a bucket with hierarchical namespace, it doesn't find folders that have no objects, and on a Rapid bucket, it creates empty objects without an appendable upload. The library caches this result for up to 10 minutes.
* Before `mkdirs` creates a directory, it checks the parent paths for conflicting files (see `analytics-core.create.items.conflict.check.enable`). With a boundary that allows writes under a prefix, a parent path outside the prefix can't be read, such as `eu` for `mkdirs("gs://example-bucket/eu/data/")`. The check skips such paths and logs one warning per `mkdirs` call that names only the bucket.
* Downscoped credentials don't inherit the quota project of the source credentials. The client can still use `quota_project_id` from the file that `GOOGLE_APPLICATION_CREDENTIALS` specifies. To override this default, set [`user-project`](#user-project).
* The boundary applies only to credentials that the library creates. The library uses `Credentials` that you pass to `GcsFileSystemImpl` as they are, so downscope those yourself.

### Caching and Prefetching

These settings control how aggressively the library prefetches and caches metadata (like Parquet footers) and small objects in memory. Proper configuration here significantly reduces latency and redundant network calls during metadata discovery phases.

| Property | Description | Default Value |
| :--- | :--- | :--- |
| `analytics-core.footer.prefetch.enabled` | Controls whether footer prefetching is enabled. | `true` |
| `analytics-core.small-file.footer.prefetch.size-bytes` | Footer prefetch size (in bytes) for files up to 1 GB. | `51200` (50 KB) |
| `analytics-core.large-file.footer.prefetch.size-bytes` | Footer prefetch size (in bytes) for files larger than 1 GB. | `1048576` (1 MB) |
| `analytics-core.footer.cache.enabled` | Controls whether the Parquet footer cache is enabled. | `false` |
| `analytics-core.footer.cache.max-size-bytes`                 | The maximum capacity (in bytes) to hold in the Parquet footer cache.                        | `104857600` (100 MB) |
| `analytics-core.small-file.cache.threshold-bytes` | Threshold (in bytes) below which small files are cached entirely. | `1048576` (1 MB) |
| `analytics-core.small-file.cache.enabled` | Controls whether the small object cache is enabled. | `false` |
| `analytics-core.small-file.cache.max-size-bytes` | The maximum capacity (in bytes) to hold in the small object cache. | `209715200` (200 MB) |

### Read Performance and I/O Tuning

These parameters fine-tune the low-level data streaming behavior. They allow you to optimize thread concurrency, heuristic file access patterns, and vectored I/O merging to maximize data throughput against GCS.

| Property | Description | Default Value |
| :--- | :--- | :--- |
| `channel.read.chunk-size-bytes` | Chunk size for GCS channel reads. | - |
| `analytics-core.read.thread.count` | Number of threads for parallel read operations like vectored IO. | `16` |
| `analytics-core.read.vectored.range.merge-gap.max-bytes` | Maximum gap (in bytes) between ranges to merge in vectored reads. | `4096` (4 KB) |
| `analytics-core.read.vectored.range.merged-size.max-bytes` | Maximum size (in bytes) of a merged range in vectored reads. | `8388608` (8 MB) |
| `analytics-core.read.inplace-seek-limit-bytes` | In-place seek limit (in bytes). | `131072` (128 KB) |
| `analytics-core.read.file-access-pattern` | File access pattern. Supported values: `RANDOM`, `SEQUENTIAL`, `AUTO_SEQUENTIAL`, `AUTO_RANDOM`. | `AUTO_SEQUENTIAL` |
| `analytics-core.read.bidi.timeout-seconds` | Timeout (in seconds) for opening a bidi read session and for synchronous channel reads through it. Asynchronous vectored reads are not bounded by this timeout. Applies only when `client.protocol` is `BIDI`. | `10` |
| `analytics-core.adaptive-read.sequential-read-threshold` | Threshold for number of sequential reads to switch to sequential mode. | `3` |
| `analytics-core.random-read.min-request-size` | Minimum request size for random reads. If the requested read size is smaller, it reads up to this size. | `131072` (128 KB) |

### Write and Upload Options

These settings control how the library writes objects: the upload strategy and its buffers, the overwrite rule, and appendable writes.

| Property | Description | Default Value |
| :--- | :--- | :--- |
| `channel.write.upload-type` | Upload strategy for object writes. Supported values: `CHUNK_UPLOAD` (resumable upload from an in-memory buffer of one chunk), `WRITE_TO_DISK_THEN_UPLOAD` (buffers the object in a local file and uploads it on close), `PARALLEL_COMPOSITE_UPLOAD` (uploads parts in parallel as temporary objects and composes them). `JOURNALING` is not supported. Values are not case-sensitive, and `-` can be used in place of `_`. | `CHUNK_UPLOAD` |
| `channel.write.chunk-size-bytes` | Chunk size (in bytes) for `CHUNK_UPLOAD`. Must be at least `262144` (256 KB). Other upload types ignore it. | `25165824` (24 MB) |
| `channel.write.temporary-paths` | Comma-separated list of local directories in which `WRITE_TO_DISK_THEN_UPLOAD` creates its buffer files. When unset, it uses the `google-cloud-storage` directory under the JVM temporary directory (`java.io.tmpdir`). | - |
| `channel.write.pcu.buffer.count` | Number of buffers in the buffer pool of `PARALLEL_COMPOSITE_UPLOAD`, shared across concurrent writers on the same client. Must be positive. | `1` |
| `channel.write.pcu.buffer.capacity-bytes` | Capacity (in bytes) of each buffer in that pool. Must be positive. | `33554432` (32 MB) |
| `channel.write.pcu.part-file.cleanup-type` | When `PARALLEL_COMPOSITE_UPLOAD` deletes its temporary part objects. Supported values: `ALWAYS`, `ON_SUCCESS` (only after a successful upload), `NEVER`. Values are not case-sensitive, and `-` can be used in place of `_`. | `ALWAYS` |
| `channel.write.pcu.part-file.name-prefix` | Prefix for the names of the temporary part objects of `PARALLEL_COMPOSITE_UPLOAD`. With the default empty prefix, temporary part names start with `/`. | `""` |
| `channel.write.overwrite-existing` | Controls whether a write may replace an existing object. With `false`, the write carries a precondition that the object does not exist, and it fails with `FileAlreadyExistsException` if the object exists. | `true` |
| `channel.write.disable-gzip-content` | Controls whether uploads are sent without gzip compression of the request body. Applies only when `client.protocol` is `HTTP`. | `true` |
| `channel.write.bidi.enabled` | Enables appendable writes. They work only on zonal buckets that use the Rapid storage class, and they require `client.protocol` `BIDI`; any other protocol is rejected. When enabled, writes bypass `channel.write.upload-type`, `channel.write.chunk-size-bytes`, `channel.write.temporary-paths`, and `channel.write.pcu.*`, though client creation still validates those settings. | `false` |
| `channel.write.bidi.finalize-on-close` | Controls whether closing an appendable write finalizes the object. With `false`, the object stays appendable; Cloud Storage does not finalize it automatically. Writes that are not appendable always finalize on close. | `false` |

### Retry Options

These settings control how many times the underlying Cloud Storage client retries a failed request, how long it waits between attempts, and how long it keeps trying in total. Properties that are not set keep the `google-cloud-storage` SDK defaults; the default values listed below are the SDK defaults at the time of writing and may change with the SDK version. When only one of `analytics-core.retry.initial-delay-ms` and `analytics-core.retry.max-delay-ms` is set, the other resolves to its SDK default before validating that the initial delay does not exceed the maximum delay. Which errors are retried is still decided by the SDK's idempotency-aware retry strategy.

| Property | Description | Default Value |
| :--- | :--- | :--- |
| `analytics-core.retry.max-attempts` | Maximum number of attempts per operation, including the initial attempt. `1` disables retries. Must be at least `1`. | SDK default (`6`) |
| `analytics-core.retry.initial-delay-ms` | Delay (in milliseconds) before the first retry. Must be positive and must not exceed `analytics-core.retry.max-delay-ms`. | SDK default (`1000`, 1 s) |
| `analytics-core.retry.delay-multiplier` | Factor by which the retry delay grows after each attempt. Must be at least `1.0`. | SDK default (`2.0`) |
| `analytics-core.retry.max-delay-ms` | Maximum delay (in milliseconds) between two attempts. Must be positive and at least `analytics-core.retry.initial-delay-ms`. | SDK default (`32000`, 32 s) |
| `analytics-core.retry.total-timeout-ms` | Total time budget (in milliseconds) across all attempts of a single operation. Must be positive. | SDK default (`50000`, 50 s) |

### Directory Operations

These settings control how `getFileInfo`, `listFileInfo`, `mkdirs`, `delete` and `rename` handle directories and buckets.

| Property | Description | Default Value |
| :--- | :--- | :--- |
| `analytics-core.hierarchical.namespace.enable` | Controls whether the library uses the Storage Control folder API on buckets with hierarchical namespace (HNS). Set to `false` to handle every bucket as a flat-namespace bucket: on an HNS bucket, folders that have no objects are then not found, `mkdirs` creates 0-byte directory marker objects, `delete` removes objects client-side (which may leave empty folders behind), a directory `rename` moves objects one by one and may leave empty source folders behind, and flat-namespace options such as `analytics-core.implicit.dir.repair.enable` and `analytics-core.marker.file.pattern` apply. | `true` |
| `analytics-core.metadata.lookup.parallel.enable` | Controls whether independent metadata lookups of one call, such as the object lookup and the directory lookup of `getFileInfo`, run in parallel on a thread pool. Set to `false` to run them one after the other on the calling thread; a lookup whose result is not needed is then skipped. | `true` |
| `analytics-core.create.items.conflict.check.enable` | Before `mkdirs` creates a directory, checks that no file exists at the target path or any of its parent paths, with one `storage.objects.get` request per path level. The check is best-effort: it isn't atomic with concurrent writes, and it skips paths that the caller can't read. | `true` |
| `analytics-core.implicit.dir.repair.enable` | When deleting or renaming an object or directory on a flat-namespace bucket, performs a best-effort repair to create a 0-byte directory marker for its immediate parent directory (for a rename, the parent of the source) if the parent was implicit. To check the parent, each delete of an item that is not at the top level of the bucket sends one extra `storage.objects.get` request. A rename of such an item sends it once its own source and destination checks have passed and the source is not already at the destination, just before it moves anything; a failure while moving, including the checks a directory rename makes on its source and its listed objects, can come after the request was sent. Ignored on HNS buckets. | `true` |
| `analytics-core.bucket.delete.enable` | Controls whether `delete` removes the bucket resource itself after verifying emptiness (non-recursive) or clearing contents (recursive). | `false` |
| `analytics-core.hierarchical.namespace.recursive-delete.enable` | Controls whether recursive directory deletes on HNS buckets use the Storage Control `DeleteFolderRecursive` long-running operation. Set to `false` to list and delete objects and folders client-side instead. With `true`, `delete` still blocks: it waits for the operation until the client library stops polling (about 5 minutes with the library defaults) and then fails with an `IOException` without cancelling the operation, which may still finish on the server. A `delete` that is retried after such a timeout or after an interrupt can fail with `FileNotFoundException` or return normally while the earlier operation is still removing the subtree. | `true` |
| `analytics-core.marker.file.pattern` | Regular expression matching relative filenames (for example, `_SUCCESS`) moved in a second phase after non-marker files during flat-namespace directory renames. Validated on its own before being compiled as `^(?:.+/)?(?:<pattern>)$`, and never matched against directory placeholders. Don't add `^` or `$` anchors: the library adds them, and a leading `^` limits the match to files directly under the renamed directory. Patterns ending with a `(?x)` `#` comment or an unterminated `\Q` are rejected when wrapped. Ignored on HNS buckets. | - |
| `batch.threads` | Maximum number of threads that send the requests of one batch operation, such as the object deletes of a recursive `delete` or the object moves of a flat-namespace directory `rename`. `0` sends them on the calling thread. Must be between `0` and `1024`. | `15` |
| `max.requests.per.batch` | Maximum number of object deletes sent in one HTTP batch request, so that up to `batch.threads` times this many deletes are in flight. `1` sends every delete in its own request. Applies only when `client.protocol` is `HTTP`; over gRPC each object is deleted with its own request. Must be positive; values above `100` (GCS's batch limit) are clamped to `100` with a warning. During a recursive HTTP delete with batching enabled, failed batch items are retried individually until one retried delete exhausts its retry budget on a retryable error; remaining slices then send each object once in a batch without further per-object retries (in-flight retries still finish). A transient error on one of those objects then fails the `delete`, which is safe to run again. Note: due to a `google-cloud-storage` SDK limitation (`Storage#batch()`), the outer `POST /batch/storage/v1` HTTP request does not inherit `analytics-core.auth.http.{connect,read}-timeout-ms` (uses the HTTP client's 20 s default) or custom `user-agent` headers. | `15` |

Before it moves anything, `rename` looks up the source and the destination, and may also look up the parent directory of the destination and—when `GcsRenameOptions#isMoveIntoExistingDirectory()` is `true` and the destination is an existing directory—the target inside it. Each lookup sends a `storage.objects.get` request, a `storage.objects.list` request (a folder lookup on HNS buckets), or both. These lookups are not atomic with the move, so a concurrent writer can change the source or the destination in between. Each object move is still protected by preconditions: it applies only to the source generation that was looked up, and it never overwrites an existing destination object. On an HNS bucket, when `analytics-core.hierarchical.namespace.enable` is `true` and bucket metadata lookup (`storage.buckets.get`) succeeds, a directory `rename` is one atomic operation on the server; it waits for the long-running operation (similar to the recursive `delete` described for `analytics-core.hierarchical.namespace.recursive-delete.enable`) until the client library stops polling (about 5 minutes with the library defaults), and it then fails with an `IOException` without cancelling the operation, which may still finish on the server. Under the default exact-target mode (`GcsRenameOptions#isMoveIntoExistingDirectory()` is `false`), retrying a partially failed flat-namespace directory `rename` once any object has moved into `dst` throws `FileAlreadyExistsException` before moving anything else. When `GcsRenameOptions#isMoveIntoExistingDirectory()` is `true`, a partially failed flat-namespace directory `rename` must not be retried with the same `(src, dst)` arguments: if `dst` was previously missing and any object moved into it, a retry sees `dst` as an existing directory and either moves the remaining objects (including markers) under `dst/<src-leaf-name>/` and returns normally or throws `FileAlreadyExistsException` if a child named `<src-leaf-name>` already moved; if `dst` already existed and any object moved into `dst/<src-leaf-name>/`, a retry throws `FileAlreadyExistsException`.

### Telemetry and Monitoring

These settings enable the emission of deep internal metrics—such as cache hit rates, operational durations, and throughput—to local logging consoles or distributed OpenTelemetry backends like Google Cloud Monitoring.

| Property | Description | Default Value |
| :--- | :--- | :--- |
| `analytics-core.telemetry.logging.enabled` | Controls whether logging telemetry reporter is enabled. | `false` |
| `analytics-core.telemetry.logging.level` | Specifies the log level for logging telemetry events. Supported: `TRACE`, `DEBUG`, `INFO`, `WARNING`, `ERROR`. | `DEBUG` |
| `analytics-core.telemetry.opentelemetry.enabled` | Controls whether OpenTelemetry integration is enabled. | `false` |
| `analytics-core.telemetry.opentelemetry.provider-type` | Specifies the OpenTelemetry provider type. Supported: `GLOBAL`, `LOGGING`, `CLOUD_MONITORING`. | `GLOBAL` |
| `analytics-core.telemetry.opentelemetry.export-interval-seconds` | The export interval in seconds for OpenTelemetry periodic metric readers. | `60` |
| `analytics-core.project-id` | Google Cloud project ID for exporting OpenTelemetry metrics (specifically for `CLOUD_MONITORING`). | - |

## Notes

* **Cloud Monitoring Flush Timeout**: When using `CLOUD_MONITORING` as the OpenTelemetry provider type, closing the last active GCS client instance triggers a telemetry flush. This operation is synchronous and can block the closing thread for up to 10 seconds to ensure all remaining metrics are successfully exported to Google Cloud Monitoring before the application shuts down.
