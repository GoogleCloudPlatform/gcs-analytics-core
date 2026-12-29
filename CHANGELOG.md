# Changelog

## [1.8.0](https://github.com/GoogleCloudPlatform/gcs-analytics-core/compare/v1.7.0...v1.8.0) (2026-12-29)


### Features

* **client,core:** add dictionary-read triggers and hit-rate guardrails for predictive prefetching ([#574](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/574)) ([1f3c4de](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/1f3c4de2614eeab437d54502729258167da41f83))
* **client,core:** add PrefetchScheduler to fetch byte ranges ahead of reads ([#519](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/519)) ([2637224](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/2637224003212ebff4c54976deacd535c350b25a))
* **client,core:** prefetch the next row group and drop prefetches the reader passed ([#576](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/576)) ([9326de6](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/9326de6a1d65ad97aa45a1ab03fd46094f8dc38b))
* **client,core:** wire predictive prefetching into GcsFileSystem and the input stream ([#553](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/553)) ([d2d41cf](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/d2d41cf2576a9a1e96952ca35b065af2ddcf826e))
* **client:** add atomic moveObject to GcsClient ([#474](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/474)) ([159f7d1](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/159f7d1a77c105889e3f853fc5045dc1cde00655))
* **client:** add BatchExecutor and batch.threads option ([#460](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/460)) ([710caa9](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/710caa95deab432a81f990955f0ba8f1606eabf3))
* **client:** add CachedRange for prefetched byte ranges ([#497](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/497)) ([84c0cd5](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/84c0cd5e7fa9e74cb91e2aca305fe8598cbf73a2))
* **client:** add deleteFolder to GcsClient for HNS buckets ([#475](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/475)) ([b4f4148](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/b4f4148534e69f08feec1aa4b4445222e47a18b4))
* **client:** add deleteObject and deleteBucket to GcsClient ([#473](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/473)) ([ec4f83a](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/ec4f83a2e74cea3e59cba7d9ad3ea4f7831e0072))
* **client:** add GcsClient.listObjectsPage and FakeGcsClientImpl support ([#465](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/465)) ([ca3d5cc](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/ca3d5cc1a53c33ad7454a2bc919312f33376c655))
* **client:** add GcsListOptions and GcsListPage for GCS listing ([#464](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/464)) ([e40aea4](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/e40aea4a05beee170661ae08614d87136a6f2b18))
* **client:** add listFileInfo to GcsFileSystem ([#515](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/515)) ([dc3104d](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/dc3104d0e6dc35210e63072c8899f475e7adaa00))
* **client:** add listFolders to GcsClient for HNS buckets ([#472](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/472)) ([0ac951e](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/0ac951e90a40535a5942786e74c2f8cdca2f7acf))
* **client:** add moveObject retry recovery and NamespaceStrategy#renameDirectory ([#549](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/549)) ([86458da](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/86458dae946f5785f6b342201332f91bcd730709))
* **client:** add PrefetchBufferCache for prefetched byte ranges ([#506](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/506)) ([b0209d3](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/b0209d3b35a1ff440936df55599df2d3372a0df0))
* **client:** add renameFolder to GcsClient for HNS buckets ([#476](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/476)) ([638127f](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/638127fd7b1810427e9edb5dae8a25bab382c5e7))
* **client:** add SchemaAccessHistory to remember the columns read per Parquet schema ([#543](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/543)) ([9744649](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/97446499b3f1cf31aa81b3335af02feab15179ad))
* **client:** add server-side deleteFolderRecursive to GcsClient ([#477](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/477)) ([1ae87d7](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/1ae87d78cdad32b4df095ae1ded7aa548e5ad545))
* **client:** coalesce adjacent ranges in GcsBidiReadChannel.readVectored() ([#429](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/429)) ([497b11d](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/497b11d5adc80735163568e8dbbaed959f45acb8))
* **client:** implement delete in GcsFileSystem and NamespaceStrategy ([#544](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/544)) ([aee0769](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/aee0769cf5179ecbb49b0587698d713bfd4dd938))
* **client:** Implement mkdirs in GcsFileSystem and NamespaceStrategy ([#400](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/400)) ([64dc873](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/64dc873a57e475a8547e6a56bd28b1b64902627e))
* **client:** implement rename in GcsFileSystem ([#554](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/554)) ([15dc6fa](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/15dc6fa9a9fcb96889ca741bf546ada0a7d752d4))
* **client:** record telemetry for directory operations ([#562](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/562)) ([d6891ea](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/d6891eaa54184595cc50aa0441753bacaa55cbcd))
* **client:** serve vectored reads from PrefetchBufferCache ([#513](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/513)) ([8940ab5](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/8940ab51b325c7aa70a1cf5248042e4eac5b82eb))
* **client:** share HTTP batch-delete retry budget across recursive delete slices ([#555](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/555)) ([256c9d6](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/256c9d6c42ee4232cb928b5044acca1be4273a7d))
* **core:** add footer-triggered predictive prefetching for Parquet reads ([#552](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/552)) ([5143c92](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/5143c92f8489dc49459b1e7bbf19aa45506e08df))
* **core:** add safe decoding helpers for Parquet footers ([#423](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/423)) ([f9f422d](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/f9f422de1557086a220cf718031ae11ffd9aafc0))
* **core:** parse Parquet footers into a byte-range layout bounded by the object ([#424](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/424)) ([44fae07](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/44fae07fb5a378473198dcae5f97dcf7850ef496))


### Bug Fixes

* **client:** fail fast on null buffer and Errors in GcsWriteChannel ([#522](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/522)) ([da9d1ce](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/da9d1ce53d8a764fda9779d9b16315fe60ada2e3))
* **client:** fail queued reads on GcsFileSystemImpl shutdownNow ([#545](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/545)) ([97d2a1c](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/97d2a1cf935f0d8a60a1ce9b155a45642504290b))
* **client:** guard RandomReadStrategy reopen state and limit overflow ([#534](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/534)) ([4f3cfe7](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/4f3cfe773a0f3095d349b80619b8a14c9dd0fbbb))
* **client:** guard SequentialReadStrategy reopen state on failure ([#561](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/561)) ([5c39a17](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/5c39a177dcf094454ab768af9a267925f5f3682b))
* **client:** harden buffer and offset bounds in PrefetchBufferCache ([#517](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/517)) ([271b3ff](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/271b3ff98b81a8bfdf378bd873ffcd6d0f458ba5))
* **client:** normalize cache option parsing via getTrimmedValue ([#482](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/482)) ([0acf259](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/0acf259aafe99097a97ddab595d993341525cde9))
* **client:** normalize GcsClientOptions via getTrimmedValue and Locale.ROOT ([#481](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/481)) ([3a495c4](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/3a495c4ce63561323f9f79607140e64c0ab60a05))
* **client:** normalize GcsFileSystemOptions parsing via getTrimmedValue ([#489](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/489)) ([1adcf80](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/1adcf8069587140d297c4de440a2463e4e502086))
* **client:** normalize GcsVectoredReadOptions parsing via getTrimmedValue ([#491](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/491)) ([d283323](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/d283323b4e3c5b83ec3f8570351fe9785985933b))
* **client:** normalize read and write option parsing via getTrimmedValue ([#483](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/483)) ([b140d8c](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/b140d8c0e9745a2702de3cc9b9d33b7a0bcbed65))
* **client:** parse chunk-size, thread-count, and merge options via safeParseInteger ([#471](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/471)) ([c9561a2](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/c9561a229a1b749238e9b222c7f20d7cdfb9d449))
* **client:** preserve pinned content generation in GcsClientImpl metadata lookups ([#535](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/535)) ([21c3bf3](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/21c3bf37ed177dc547eb21d49b543ef0356d1cdf))
* **client:** reject https scheme in proxy address configuration ([#537](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/537)) ([e6dcfa5](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/e6dcfa5c784ff4ba8c0199f4f0d1f5816b71065d))
* **client:** reject non-object itemIds in create and createWriteChannel ([#523](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/523)) ([c5f7a51](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/c5f7a51fca4d60c37e7273ab1733c60d9623b6de))
* **client:** reject null options and prefix in GcsPrefetchOptions ([#556](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/556)) ([ccc26be](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/ccc26bee59462ee8f75fafe64b1c1965f61ff727))
* **client:** reject out-of-range proxy ports in GcsAuthOptions ([#516](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/516)) ([b206223](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/b2062230ef46ca5aea0d239163c7922fc913794e))
* **client:** scope HTTP proxy authentication per NetHttpTransport ([#547](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/547)) ([348e617](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/348e617030cc750556e33cccd7737a2bc966bc09))
* **client:** validate positive readThreadCount in GcsFileSystemOptions ([#532](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/532)) ([98ea1b5](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/98ea1b5f46b52356f51a917e8781c67398393803))
* **client:** validate timeout does not overflow int in GcsAuthOptions ([#485](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/485)) ([218ee96](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/218ee96c68a5ec5280afc945cf9e4bea251c5cbe))
* **common:** key Cloud Monitoring OpenTelemetry SDK per configuration ([#536](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/536)) ([e178d1b](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/e178d1b3dd23594ccca2b014172ee608cf272b9c))
* **common:** normalize telemetry options via getTrimmedValue and Locale.ROOT ([#484](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/484)) ([ac184ad](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/ac184ad74e664b85a7e40f8db2e3911c4c0e2310))
* **common:** reject null options and prefix in telemetry option factories ([#546](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/546)) ([7a6a3bd](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/7a6a3bd21dd524a3fdd8964e73ab12461d117b88))
* **common:** report underflow and validate nulls in safeParseInteger ([#541](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/541)) ([d9cb287](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/d9cb2878f46cf2f2c15624e3979d5db04b7ab0f1))
* **common:** validate positive exportIntervalSeconds in OpenTelemetryOptions ([#540](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/540)) ([22c1980](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/22c1980d810286965f29d7c08c1ab6496fff1071))
* **core:** make GcsAnalyticsCoreOptions immutable and null-safe ([#492](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/492)) ([d7f26ce](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/d7f26cebb20c1d03c0ca364740d0fd5e01d44d3b))
* **core:** make output stream close idempotent and guard writes ([#490](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/490)) ([0ccb0fa](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/0ccb0fa10752f4034bd447298312466c0da35122))
* **core:** reject null source and byteRanges in PrefetchScheduler.schedule ([#550](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/550)) ([cc84d6d](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/cc84d6dd5ba5bbc5ec2610dd8aac6326892ce40b))
* **deps:** upgrade OpenTelemetry to 1.68.0 via opentelemetry-bom ([#571](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/571)) ([9a50419](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/9a50419f6d6b535499bdddc04813b9e35cba1c91))


### Performance Improvements

* **client,core:** run prefetch reads at low priority with foreground promotion ([#558](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/558)) ([5325443](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/5325443c64a94af8764643f3f8e921c9336098b8))


### Documentation

* document client.protocol and retry options in CONFIGURATION.md ([#470](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/470)) ([980a326](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/980a32636d109877fdd70821964ab8262f1c28bc))
* document HNS and parallel-lookup options and clarify rename and delete notes ([#563](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/563)) ([3003d8a](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/3003d8a62cb92c4206a79b9503ab516ade8a05d8))
* document write and upload options in CONFIGURATION.md ([#564](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/564)) ([2147535](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/2147535e7b5f33f20a4b62ad0ff1184c92687ae5))

## [1.7.0](https://github.com/GoogleCloudPlatform/gcs-analytics-core/compare/v1.6.0...v1.7.0) (2026-11-02)


### Features

* **client:** support Credential Access Boundary (downscoped) credentials ([#413](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/413)) ([70b526f](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/70b526f0fa9e6a12cccb23fff87ddc1fcecf6a4b))
* **core:** add a byte-range layout model for Parquet files ([#420](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/420)) ([e946bf0](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/e946bf048cf3438e8418619a804d9641414ec041))


### Bug Fixes

* **client:** install proxy credentials before the first HTTP connection ([#418](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/418)) ([6a6d7ae](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/6a6d7ae80a4898697d659360a383dc9ae09a3895)), closes [#416](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/416)
* **client:** keep Guava types out of GcsFileSystemImpl constructor signatures ([#456](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/456)) ([f425f88](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/f425f8883d6d24c479d0d0c806ffd259a0e88db8))
* **deps:** align libraries-bom at 26.84.0, remove redundant storage BOM, and import google-api-client-bom 2.9.2 ([#448](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/448)) ([73569ea](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/73569eafb561d8f177b4d6d90212337ea49bfaf4))


### Performance Improvements

* **client:** avoid O(N^2) copying in VectoredIoUtil.mergeGcsObjectRanges ([#428](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/428)) ([fd3284a](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/fd3284a684406a5a93950a08a439205cdaaaaa06))
* **client:** avoid URI reparsing and eager formatting on channel open ([#452](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/452)) ([e959e40](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/e959e401cfab1c3ca705daaad1d93b3f519b8625))
* **client:** cache reflective metadata accessors per channel class ([#437](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/437)) ([1f839b0](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/1f839b067b5b9da36fbb4467e3476bc3e20f6f68))
* **core:** avoid stream and case-folding allocations on channel open ([#450](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/450)) ([6e01c95](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/6e01c953029a1a1228a441a32926df75ddf6d485))

## [1.6.0](https://github.com/GoogleCloudPlatform/gcs-analytics-core/compare/v1.5.0...v1.6.0) (2026-10-28)


### Features

* Add client methods and update DTO structures for getFileInfo  ([#363](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/363)) ([408eb04](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/408eb04c8ba6e5d7dfdcb95aea0cb2c4cb75c085))
* **client,core:** propagate lazily resolved GcsItemInfo to ReadStrategy and InputStream ([#395](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/395)) ([85b1173](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/85b11731e1310a647c85299d0543f76b48687387))
* **client:** 1/5 Config based authentication - add authentication configuration options ([#376](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/376)) ([d58e7ae](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/d58e7ae0b3e81b454cece1eb15fb7b96aea698a2))
* **client:** Add configurable retry settings ([#403](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/403)) ([bc28abc](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/bc28abceda0335eea0772ef5c81343b618ccebc9))
* **client:** Add createBucket, createEmptyObject, and createFolder to GcsClient ([#397](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/397)) ([167fd44](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/167fd4477593d01e783a35674f465a7accbf8410))
* **client:** add GCS credentials factory ([#385](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/385)) ([f0e4a2a](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/f0e4a2a368c2c1a47886da217572ed5700ea643e))
* **client:** add GcsBidiWriteChannel for bidi appendable uploads ([#366](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/366)) ([bd8e202](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/bd8e20219c0f7f5ab45eeb1bd801ca09c7ae62dd))
* **client:** add HTTP transport factory with proxy support ([#380](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/380)) ([ecebdb6](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/ecebdb689e7cf6d20a9454fec8cdbb99d7b7e233))
* **client:** apply proxy and HTTP timeouts to GCS data requests ([#401](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/401)) ([a890372](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/a890372628d83a67c4cb7c51010bce48125c0feb))
* **client:** Implement getFileInfo for HNS and Flat Bucket in GcsFileSystem ([#389](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/389)) ([f6553d3](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/f6553d3ef3823f0a8bcc2f208d2888d06892656c))
* **client:** wire authentication into GcsFileSystem ([#387](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/387)) ([ea3c90b](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/ea3c90bc95bd62171b64a1a09a1bc2e3e654c65e))
* **core:** add speculative footer prefetching when file size is unknown ([#396](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/396)) ([f95d064](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/f95d064a5b78ac25b7136fad51ec5975587d947c))
* Implement Cached and Lazy Executor Service for getFileInfo ([#357](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/357)) ([0c8135b](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/0c8135b819481a12a1d63edc7b7b1990f86d80a1))
* Introduce Hns and Flat strategy and integrate with GcsFileSystem ([#311](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/311)) ([3542db3](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/3542db3dd25357a23ac3e0a5201365061c6d59ff))


### Bug Fixes

* **client:** namespace auth config keys under analytics-core.auth ([#383](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/383)) ([d06d3ce](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/d06d3cee6050331e70af50c412fa19954e0ceaf3))
* **client:** set User-Agent header on StorageControlClient ([#399](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/399)) ([5d5d140](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/5d5d140679a7d3a5053555c05e663374a016a54c))
* **client:** Throw FileNotFoundException from getGcsObjectInfo when object not found  ([#371](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/371)) ([ae0187c](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/ae0187c9ce393a890dc1426f7d0af6c2486576a1))
* **client:** translate 404 StorageException on read into FileNotFoundException ([#392](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/392)) ([176b1cf](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/176b1cf0d365c6d61bb1c24d4325954e67ab10a7))
* **client:** unwrap OTel-decorated channels and defer metadata extraction flag until read ([#394](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/394)) ([1112962](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/111296204091b66a5db1fd8dd92d966147da581e))
* **deps:** bump libraries-bom to 26.91.0 to pick up google-api-client 2.9.2 (distrusted root CAs) ([#425](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/425)) ([2bc962e](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/2bc962ea94996aafa20bc0685d6a1f795b0645b9))


### Performance Improvements

* **client:** avoid per-channel 128 KiB skipBuffer allocation on seek ([#422](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/422)) ([6d0749e](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/6d0749e67e1163ab7138cd8553b594f2dc74fcd9))
* **common:** cut telemetry allocation on the read/write path; unscoped metric ids are now UNKNOWN ([#378](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/378)) ([1784537](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/1784537f810d9a309033f5ef67fc006c6d10ac91))

## [1.5.0](https://github.com/GoogleCloudPlatform/gcs-analytics-core/compare/v1.4.0...v1.5.0) (2026-08-04)


### Features

* **client:** support content-type/encoding in write options and fix overwrite behavior ([#344](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/344)) ([d95a9db](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/d95a9db7caf1bc1117319e0db87aa11460046e41))
* **core:** Add GoogleCloudStorageOutputStream to the core module and integrate with GcsWriteChannel ([#291](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/291)) ([871a64e](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/871a64ec9ee8145292e6dcd78cc6ccc2ad5640ab))
* **core:** Allow passing explicit GcsWriteOptions to GoogleCloudStorageOutputStream ([#352](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/352)) ([4219ec9](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/4219ec9ecf68a434dc12129caaea37b25065e58f))
* **core:** Integrate telemetry for the write path ([#347](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/347)) ([9796a75](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/9796a757943fdb0a6b4e0f59b8d56d359130a3c3))
* Extract object metadata on first read operation in GCS ([#333](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/333)) ([42b45af](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/42b45af6e014418645043dad49de97ca22329d09))
* implement bidi vectored reads  ([#289](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/289)) ([60bb286](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/60bb286ff26d372c2472c1dd5d76cc07118a9a5f))
* Implement non-vectored reads in bidi channel ([#335](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/335)) ([1cdc094](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/1cdc09404c45c6ece787d9ecb8d71a98097f3a65))
* Integrate GcsWriteChannel in Gcsclient interface ([#287](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/287)) ([ec715f5](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/ec715f5a470a99e56dd6edb3b2e1614896005611))
* Introduce BucketProperties and add BucketPropertiesCache in AnalyticsCacheManager ([#305](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/305)) ([e45feaa](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/e45feaaeba44c27c9472a8021d567a630ff2aa59))


### Bug Fixes

* Updating adaptive read documentation. ([#355](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/355)) ([0fa1933](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/0fa1933ebe8f2d551d6e763e510d64cd899951b7))

## [1.4.0](https://github.com/GoogleCloudPlatform/gcs-analytics-core/compare/v1.3.1...v1.4.0) (2026-06-26)


### Features

* **client:** implement cache management and integrate with GcsFileSystem ([#282](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/282)) ([d998d65](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/d998d65487cfa2efa5c20c4e2e8a1e7775b5b67d))
* **common:** add Cloud Monitoring OpenTelemetry provider ([#309](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/309)) ([92cb75c](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/92cb75cebe1298f79902f343d4b3c4712e6036bd))
* **core:** implement in-memory caching for small objects bounded by byte size ([#325](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/325)) ([a33c7ca](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/a33c7ca2523462af5e51f2f2d0a8a2fffdc4df4e))
* **core:** restrict GcsFooterOptimizer to parquet files only ([22253fe](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/22253fe564b6dd37fe2277543d3fe61f9cb4efeb))
* Implement Footer Cache and Small Object Prefetch Optimizer and integrate with GCS InputStream [4/4] ([#314](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/314)) ([22253fe](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/22253fe564b6dd37fe2277543d3fe61f9cb4efeb))
* Implement GcsWriteChannel ([#268](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/268)) ([be232a7](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/be232a7ca0ff828815c884d2416a6f23f525fbd8))


### Bug Fixes

* Modify default value of file access pattern to auto sequential. ([#316](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/316)) ([3028d33](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/3028d33971bb0331091c426c1f4c270687095b33))
* Removing otel library specific metrics. ([#322](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/322)) ([3ed0869](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/3ed0869997929b16e3a4f658c9168f8f93de679b))


### Documentation

* Standardize the default values format in CONFIGURATION file ([#327](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/327)) ([2769f8c](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/2769f8c70e0ebcc0e518587272e295180863b806))

## [1.3.1](https://github.com/GoogleCloudPlatform/gcs-analytics-core/compare/v1.3.0...v1.3.1) (2026-06-09)


### Bug Fixes

* Update min-range-request size for random read to 128KiB. ([#298](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/298)) ([5178b6d](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/5178b6d5cfcee6e19b967873916aee812d6a00ee))

## [1.3.0](https://github.com/GoogleCloudPlatform/gcs-analytics-core/compare/v1.2.3...v1.3.0) (2026-06-04)


### Features

* Add adaptive range read for GCS ([#278](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/278)) ([acabb0b](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/acabb0b39175817faf17e7b20aa97b3738a198e4))
* Add telemetry in gcs-analytics-core classes ([84ed4c9](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/84ed4c9c5e4b784b253092f4a2e9ede22ec64269))


### Bug Fixes

* **deps:** update all non-major dependencies ([#206](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/206)) ([fc6181d](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/fc6181d679a5b25597fde35e7084ed32a21ba68e))
* Prepend unique identifier and version in user agent ([98949ae](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/98949aede80c58272b638957f2096ff58075517b))

## [1.2.3](https://github.com/GoogleCloudPlatform/gcs-analytics-core/compare/v1.2.2...v1.2.3) (2025-12-17)


### Bug Fixes

* disable small object prefetching by default ([#212](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/212)) ([f937976](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/f937976080421222b9e6277343138dcb2969e4a0))

## [1.2.2](https://github.com/GoogleCloudPlatform/gcs-analytics-core/compare/v1.2.1...v1.2.2) (2025-12-16)


### Bug Fixes

* **deps:** update all non-major dependencies ([#178](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/178)) ([8c39eb5](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/8c39eb5f521d77c48bc2f39378a1de1c87247c78))
* update vectored IO implementation to send bounded request ([#209](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/209)) ([0cf53d7](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/0cf53d7336e191d7bfb4ccc9ebac5b70de98945e))

## [1.2.1](https://github.com/GoogleCloudPlatform/gcs-analytics-core/compare/v1.2.0...v1.2.1) (2025-12-01)


### Bug Fixes

* configuration flags names for GcsReadOptions ([#195](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/195)) ([9aab5ce](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/9aab5ce32816243432bd66e6658d28c8d11e87cb))

## [1.2.0](https://github.com/GoogleCloudPlatform/gcs-analytics-core/compare/v1.1.2...v1.2.0) (2025-11-29)


### Features

* Avoid unnecessary metadata API calls ([#190](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/190)) ([94ae0de](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/94ae0dece5b0a39780e418e03c3fea939f0786c8))


### Bug Fixes

* **deps:** update all non-major dependencies ([#161](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/161)) ([d97a66d](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/d97a66d5e1dfc3118971eda84a7d35fde7686289))
* set chunk-size configuration in read channel. ([#192](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/192)) ([d78fa18](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/d78fa180b6d6d1c884dc2cd3b9024946541eedb0))

## [1.1.2](https://github.com/GoogleCloudPlatform/gcs-analytics-core/compare/v1.1.1...v1.1.2) (2025-10-15)


### Bug Fixes

* **deps:** update all non-major dependencies ([#128](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/128)) ([ffe980b](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/ffe980bbb52d22febad52c176484ea9c18e2a062))
* EOF issue when client requests read with larger buffer than filesize for cached small objects ([3b94dbc](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/3b94dbc1cde466bac5a5a110244afc48e78d872e))
* fix EOF error when readBuffer size is more than fileSize in case of small object cache ([568009f](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/568009f0e7055b23543130487216c5e067882a83))

## [1.1.1](https://github.com/GoogleCloudPlatform/gcs-analytics-core/compare/v1.1.0...v1.1.1) (2025-10-14)


### Bug Fixes

* make configuration flags naming consistent ([#156](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/156)) ([14f88e0](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/14f88e02074413c54c2f77609c92335a03fd5e84))
* Small object cache ([#151](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/151)) ([6dcabad](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/6dcabad2f4c29c50ebd9824907cb545924ea6bbf))

## [1.1.0](https://github.com/GoogleCloudPlatform/gcs-analytics-core/compare/v1.0.0...v1.1.0) (2025-10-08)


### Features

* Expose threaded vectored read in GcsInputStream ([#110](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/110)) ([87851f9](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/87851f9cab0714bb6f713f95355273f02f59026b))
* Implement footer prefetch ([#97](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/97)) ([abc7e9f](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/abc7e9fbdad43c7fc4dfad8f4862ede2aa35c16b))
* Implement Small object caching ([3619d01](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/3619d01d04136b19a560ba383ae170d827976ea7))
* Implement Small object caching ([8fbf4bd](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/8fbf4bd7f614882331212590f0956ba69ba9f974))


### Bug Fixes

* Add support to close fileSystem ([#109](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/109)) ([bac065a](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/bac065a006214ef0d5de5788b92a300db3c1a974))
* **deps:** update all non-major dependencies ([#112](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/112)) ([e106e0f](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/e106e0fcac55266168369b9241d93d85cd51f93b))
* **deps:** update dependency com.google.cloud:google-cloud-storage-bom to v2.57.0 ([#60](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/60)) ([b230e35](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/b230e356832386461d8477f24295644e204dd49b))
* **deps:** update dependency com.google.cloud:libraries-bom to v26.68.0 ([#90](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/90)) ([0e1a300](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/0e1a300d45578f51e3db3eb7030bba7dbb22d4a7))
* Making threadPoolSupplier final, to force initialization before use. ([#98](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/98)) ([2755564](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/2755564403844ca90fc579a93d088ccc2e24a63e))

## 1.0.0 (2025-09-15)


### Features

* initial project setup with signed artifact publishing ([#72](https://github.com/GoogleCloudPlatform/gcs-analytics-core/issues/72)) ([6e3f5e8](https://github.com/GoogleCloudPlatform/gcs-analytics-core/commit/6e3f5e89faec9cfa5242a08c2254ed8a93cf7c1b))
