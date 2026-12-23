local os = std.extVar('OS');
local cacheDirectory = std.extVar('XDG_CACHE_HOME') + '/bb_clientd';

local localStorage(name, blocksSizeBytes, keyLocationMapSizeBytes) = {
  local directory = cacheDirectory + '/' + name,
  keyLocationMap: {
    onBlockDevice: { file: {
      path: directory + '/key_location_map',
      sizeBytes: keyLocationMapSizeBytes,
    } },
    maximumGetAttempts: 16,
    maximumPutAttempts: 64,
  },
  oldBlocks: 1,
  currentBlocks: 5,
  newBlocks: 1,
  blocksOnBlockDevice: {
    source: { file: {
      path: directory + '/blocks',
      sizeBytes: blocksSizeBytes,
    } },
    spareBlocks: 1,
  },
  persistent: {
    stateDirectoryPath: directory + '/persistent_state',
    minimumEpochInterval: '300s',
  },
};

local cache(size) = {
  cacheSize: size,
  cacheDuration: '300s',
  cacheReplacementPolicy: 'LEAST_RECENTLY_USED',
};

{
  // List of clusters to which bb_clientd is permitted to connect.
  clusters:: {
    'mycluster-prod.example.com': 'api.mycluster-prod.example.com',
    'mycluster-qa.example.com': 'api.mycluster-qa.example.com',
    'mycluster-dev.example.com': 'api.mycluster-dev.example.com',
  },

  // Options that users can override.
  casBlocksSizeBytes:: 100 * 1024 * 1024 * 1024,
  filePoolSizeBytes:: 100 * 1024 * 1024 * 1024,

  // Keep decompressed chunks in memory for overlapping file reads.
  // A tiny file uses one entry, just like a chunk of a large file.
  // Set the entry count to zero to disable this cache.
  chunkCacheEntries:: 1000,

  // The key location map entries are 66 bytes and calculate with 50% fill ratio.
  averageCasBlobSizeBytes:: 5 * 1024,
  casKeyLocationMapSizeBytes:: std.ceil((self.casBlocksSizeBytes * 66) / (self.averageCasBlobSizeBytes * 0.5)),

  // Only blobs containing multiple chunks need a mapping.
  cmsBlocksSizeBytes:: 256 * 1024 * 1024,
  cmsKeyLocationMapSizeBytes:: 64 * 1024 * 1024,

  // The action cache is used as a system local cache if the instance name
  // 'local' is choosen.
  acBlocksSizeBytes:: 1024 * 1024 * 1024,
  // The key location map entries are 66 bytes and calculate with 50% fill ratio.
  averageAcBlobSizeBytes:: 1024,
  acKeyLocationMapSizeBytes:: std.ceil((self.acBlocksSizeBytes * 66) / (self.averageAcBlobSizeBytes * 0.5)),

  // Maximum supported Protobuf message size.
  maximumMessageSizeBytes: 16 * 1024 * 1024,
  maximumTreeSizeBytes: 256 * 1024 * 1024,

  // When set, don't forward credentials from Bazel to clusters and
  // office caches. Instead, use a static credentials in the form of a
  // HTTP "Authorization" header.
  authorizationHeader:: null,

  // HTTP proxy to use for all outgoing requests not going to office caches.
  proxyURL:: '',

  // If enabled, use NFSv4 instead of FUSE.
  useNFSv4:: os == 'Darwin',

  grpcClient:: function(hostname, authorizationHeader, proxyURL) {
    address: hostname + ':443',
    tls: {},
    [if authorizationHeader != null then 'addMetadata']: [
      { header: 'authorization', values: [authorizationHeader] },
    ],
    addMetadataJmespathExpression: {
      expression: |||
        {
          "build.bazel.remote.execution.v2.requestmetadata-bin": incomingGRPCMetadata."build.bazel.remote.execution.v2.requestmetadata-bin"
        }
      |||,
    },
    // Enable gRPC keepalives. Make sure to tune these settings based on
    // what your cluster permits.
    keepalive: {
      time: '60s',
      timeout: '30s',
    },
    proxyUrl: proxyURL,
  },

  // Route requests to one of the clusters listed above by parsing the
  // prefix of the instance name. This prefix will be stripped on outgoing
  // requests.
  blobstoreConfig:: function(authorizationHeader, proxyURL) {
    demultiplexing: {
      instanceNamePrefixes: {
        [cluster]: { backend: {
          grpc: {
            client: $.grpcClient($.clusters[cluster], authorizationHeader, proxyURL),
          },
        } }
        for cluster in std.objectFields($.clusters)
      },
    },
  },

  // Backends for the Action Cache and Content Addressable Storage.
  blobstore: {
    local clusters = $.blobstoreConfig($.authorizationHeader, $.proxyURL),
    // Reduce repeated FindMissingBlobs() requests from Bazel.
    local cachedClusters = { existenceCaching: {
      backend: clusters,
      existenceCache: cache(1000 * 1000),
    } },
    actionCache: { demultiplexing: { instanceNamePrefixes: {
      // Instance names starting with 'local' can be used to set up
      // bb_clientd as a system-local cache.
      'local': { backend: { 'local': localStorage('ac', $.acBlocksSizeBytes, $.acKeyLocationMapSizeBytes) } },
      // Other instance names are assumed to correspond to remote clusters.
      '': { backend: clusters },
    } } },
    contentAddressableStorage: {
      // Share the on-disk chunk store between the local cache and
      // reads from remote clusters. Remote writes go to the cluster.
      chunkStorage: { withLabels: {
        labels: {
          chunks: { 'local': localStorage('cs', $.casBlocksSizeBytes, $.casKeyLocationMapSizeBytes) {
            chunkingParameters: {
              minChunkSizeBytes: 256 * 1024,
              horizonSizeBytes: 8 * self.minChunkSizeBytes,
            },
          } },
        },
        backend: { demultiplexing: { instanceNamePrefixes: {
          'local': { backend: { label: 'chunks' } },
          '': { backend: { readCaching: {
            slow: cachedClusters,
            fast: { label: 'chunks' },
            // Limit concurrent requests forwarded on cache misses.
            replicator: { deduplicating: { concurrencyLimiting: {
              base: { 'local': {} },
              maximumConcurrency: 100,
            } } },
          } } },
        } } },
      } },
      chunkMappingStorage: { demultiplexing: { instanceNamePrefixes: {
        'local': {
          // Validation looks up chunks through the top-level chunk
          // store, so retain the prefix needed to route those lookups.
          addInstanceNamePrefix: 'local',
          backend: { chunkMappingValidating: {
            backend: { 'local': localStorage('cms', $.cmsBlocksSizeBytes, $.cmsKeyLocationMapSizeBytes) },
          } },
        },
        // Remote clusters validate mappings against their own chunks.
        '': { backend: cachedClusters },
      } } },
      // Avoid fetching the same parameters and mapping for every
      // partial file read through the virtual file system.
      cdcParameterCache: cache(100),
      chunkMappingCache: cache(10000),
      [if $.chunkCacheEntries > 0 then 'chunkCache']: cache($.chunkCacheEntries),
    },
  },

  // Schedulers to which to route execution requests. This uses the same
  // routing policy as the storage configuration above.
  schedulers: {
    [cluster]: {
      endpoint: $.grpcClient($.clusters[cluster], $.authorizationHeader, $.proxyURL),
    }
    for cluster in std.objectFields($.clusters)
  },

  // A gRPC server to which Bazel can send requests, as opposed to
  // contacting clusters directly. This allows bb_clientd to capture
  // credentials.
  grpcServers: [{
    listenPaths: [cacheDirectory + '/grpc'],
    authenticationPolicy: { allow: {} },
  }],

  // The FUSE or NFSv4 file system through which data stored in the
  // Content Addressable Storage can be loaded lazily. This file system
  // relies on credentials captured through gRPC.
  mount: {
    mountPath: std.extVar('HOME') + '/bb_clientd',
  } + if $.useNFSv4 then {
    nfsv4: {
      enforcedLeaseTime: '120s',
      announcedLeaseTime: '60s',
    } + {
      // OS specific configuration options for NFSv4.
      Darwin: { darwin: { socketPath: cacheDirectory + '/nfsv4' } },
      Linux: { linux: { mountOptions: ['vers=4.1'] } },
    }[os],
  } else {
    fuse: {
      directoryEntryValidity: '300s',
      inodeAttributeValidity: '300s',
      // Enabling this option may be necessary if you want to permit
      // super-user access to the FUSE file system. It is strongly
      // recommended that the permissions on the parent directory of the
      // FUSE file system are locked down before enabling this option.
      allowOther: true,
    },
  },

  // The location where locally created files in the "scratch" and
  // "outputs" directories of the FUSE file system are stored. These
  // files are not necessarily backed by remote storage.
  filePool: { blockDevice: { file: {
    path: cacheDirectory + '/filepool',
    sizeBytes: $.filePoolSizeBytes,
  } } },

  // The location where contents of the "outputs" are stored, so that
  // they may be restored after restarts of bb_clientd. Because data is
  // stored densely, and only the metadata of files is stored (i.e.,
  // REv2 digests), these files tend to be small.
  outputPathPersistency: {
    stateDirectoryPath: cacheDirectory + '/outputs',
    maximumStateFileSizeBytes: 1024 * 1024 * 1024,
    maximumStateFileAge: '604800s',
  },

  // Keep a small number of unmarshaled REv2 Directory objects in memory
  // to speed up their instantiation under "outputs".
  directoryCache: {
    maximumCount: 10000,
    maximumSizeBytes: 1024 * self.maximumCount,
    cacheReplacementPolicy: 'LEAST_RECENTLY_USED',
  },

  // Retry read operations performed through the virtual file system.
  // This prevents EIO errors in case of transient network issues.
  maximumFileSystemRetryDelay: '300s',

  global: {
    // Multiplex logs into a file. That way they remain accessible, even
    // if bb_clientd is run through a system that doesn't maintain logs
    // for us.
    logPaths: [cacheDirectory + '/log'],

    // Attach credentials provided by Bazel to all outgoing gRPC calls.
    [if $.authorizationHeader == null then 'grpcForwardAndReuseMetadata']: ['authorization'],

    // Optional: create a HTTP server that exposes Prometheus metrics
    // and allows debugging using pprof. Make sure to only enable it
    // when you need it, or at least make sure that access is limited.
    /*
    diagnosticsHttpServer: {
      httpServers: [{
        listenAddresses: ['127.0.0.1:12345'],
        authenticationPolicy: { allow: {} },
      }],
      enablePrometheus: true,
      enablePprof: true,
      enableActiveSpans: true,
    },
    */
  },
}
