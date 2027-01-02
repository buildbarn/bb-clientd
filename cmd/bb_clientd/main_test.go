package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-clientd/pkg/proto/configuration/bb_clientd"
	"github.com/buildbarn/bb-storage/pkg/auth"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	blobstore_configuration "github.com/buildbarn/bb-storage/pkg/blobstore/configuration"
	"github.com/buildbarn/bb-storage/pkg/capabilities"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/digest"
	bb_grpc "github.com/buildbarn/bb-storage/pkg/grpc"
	"github.com/buildbarn/bb-storage/pkg/program"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCASCapabilitiesWithIndependentScheduler(t *testing.T) {
	// The scheduler is available even when the caller can't use the CAS.
	scheduler := capabilities.NewStaticProvider(&remoteexecution.ServerCapabilities{
		ExecutionCapabilities: &remoteexecution.ExecutionCapabilities{ExecEnabled: true},
	})
	cs := capabilities.NewStaticProvider(&remoteexecution.ServerCapabilities{
		CacheCapabilities: &remoteexecution.CacheCapabilities{DigestFunctions: digest.SupportedDigestFunctions},
	})
	instance := util.Must(digest.NewInstanceName("local/project"))

	t.Run("PermissionDenied", func(t *testing.T) {
		denied := capabilities.NewAuthorizingProvider(cs, auth.NewStaticAuthorizer(func(digest.InstanceName) bool { return false }))
		provider := capabilities.NewMergingProvider([]capabilities.Provider{casCapabilitiesProvider{denied}, scheduler})
		caps, err := provider.GetCapabilities(t.Context(), instance)
		require.NoError(t, err)
		require.True(t, caps.GetExecutionCapabilities().GetExecEnabled())
		require.Nil(t, caps.CacheCapabilities)
	})

	t.Run("MissingChunkingParameters", func(t *testing.T) {
		provider := capabilities.NewMergingProvider([]capabilities.Provider{casCapabilitiesProvider{cs}, scheduler})
		_, err := provider.GetCapabilities(t.Context(), instance)
		testutil.RequireEqualStatus(t, status.Error(codes.FailedPrecondition, `Chunk Storage for instance "local/project" does not provide RepMaxCDC parameters`), err)
	})
}

func TestLocalCAS(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	t.Setenv("XDG_CACHE_HOME", dir)
	t.Setenv("OS", "Linux")
	var config bb_clientd.ApplicationConfiguration
	require.NoError(t, util.UnmarshalConfigurationFromFile("testdata/local.jsonnet", &config))
	for _, store := range []string{"ac", "cs", "cms"} {
		require.NoError(t, os.MkdirAll(filepath.Join(dir, "bb_clientd", store, "persistent_state"), 0o700))
	}

	require.NoError(t, program.RunLocal(t.Context(), func(ctx context.Context, _, dependencies program.Group) error {
		clients := bb_grpc.NewBaseClientFactory(bb_grpc.NewLazyClientDialer(bb_grpc.BaseClientDialer), nil, nil, nil)
		info, _, err := blobstore_configuration.NewCASAndACFromConfiguration(dependencies, config.Blobstore, clients, int(config.MaximumMessageSizeBytes))
		if err != nil {
			return err
		}
		server := newCASServer(info, cas.NewReaderPutter(info.ChunkStorage, info.ChunkMappingStorage), config.MaximumMessageSizeBytes)
		df := digest.MustNewFunction("local/project", remoteexecution.DigestFunction_SHA256)
		params, err := info.CDCParametersFetcher.FetchCDCParameters(ctx, df.GetInstanceName())
		require.NoError(t, err)

		// At exactly twice the minimum size, the only possible
		// decomposition is two minimum-sized chunks.
		data := bytes.Repeat([]byte{42}, int(params.MinChunkSizeBytes))
		c := chunk.NewChunk(data)
		d := c.ComputeDigest(df)
		require.NoError(t, info.ChunkStorage.Put(ctx, d, c))
		blob := bytes.Repeat(data, 2)
		blobDigest := chunk.NewChunk(blob).ComputeDigest(df)
		_, err = server.SpliceBlob(ctx, &remoteexecution.SpliceBlobRequest{
			InstanceName:     df.GetInstanceName().String(),
			DigestFunction:   df.GetEnumValue(),
			BlobDigest:       blobDigest.GetProto(),
			ChunkDigests:     []*remoteexecution.Digest{d.GetProto(), d.GetProto()},
			ChunkingFunction: remoteexecution.ChunkingFunction_REP_MAX_CDC,
		})
		require.NoError(t, err)
		got, err := cas.GetBytes(ctx, info.ChunkBytesReader, info.ChunkMappingFetcher, params, blobDigest, config.MaximumMessageSizeBytes)
		require.NoError(t, err)
		require.Equal(t, blob, got)
		return nil
	}))
}
