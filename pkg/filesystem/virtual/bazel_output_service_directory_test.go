package virtual_test

import (
	"context"
	"io"
	"sort"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-clientd/internal/mock"
	cd_vfs "github.com/buildbarn/bb-clientd/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	re_vfs "github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/bazeloutputservice"
	bazeloutputservicerev2 "github.com/buildbarn/bb-remote-execution/pkg/proto/bazeloutputservice/rev2"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/random"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"

	"go.uber.org/mock/gomock"
)

func TestBazelOutputServiceDirectoryClean(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	outputPathFactory := mock.NewMockOutputPathFactory(ctrl)
	bareContentAddressableStorage := mock.NewMockBlobAccess(ctrl)
	retryingContentAddressableStorage := mock.NewMockBlobAccess(ctrl)
	directoryFetcher := mock.NewMockDirectoryFetcher(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	dHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
	handleAllocator.EXPECT().New().Return(dHandleAllocation)
	dHandle := mock.NewMockStatefulDirectoryHandle(ctrl)
	dHandleAllocation.EXPECT().AsStatefulDirectory(gomock.Any()).Return(dHandle)
	d := cd_vfs.NewBazelOutputServiceDirectory(
		handleAllocator,
		outputPathFactory,
		bareContentAddressableStorage,
		retryingContentAddressableStorage,
		directoryFetcher,
		symlinkFactory,
		/* maximumTreeSizeBytes = */ 10000,
	)

	t.Run("InvalidOutputBaseID", func(t *testing.T) {
		// The output base ID must be a valid directory name.
		_, err := d.Clean(ctx, &bazeloutputservice.CleanRequest{
			OutputBaseId: "..",
		})
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Output base ID is not a valid filename"), err)
	})

	t.Run("NonexistentOutputPath", func(t *testing.T) {
		// The output base ID hasn't been used since startup,
		// but there may be persistent data associated with it.
		// Ensure this persistent data is removed, to ensure
		// that the next call to StartBuild() yields an empty
		// output path.
		outputPathFactory.EXPECT().Clean(path.MustNewComponent("9e6defb5a0a8a7af63077e0623279b78"))

		_, err := d.Clean(ctx, &bazeloutputservice.CleanRequest{
			OutputBaseId: "9e6defb5a0a8a7af63077e0623279b78",
		})
		require.NoError(t, err)
	})

	t.Run("ExistentOutputPath", func(t *testing.T) {
		// Create an output path.
		casFileHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
		handleAllocator.EXPECT().New().Return(casFileHandleAllocation)
		casFileHandleAllocator := mock.NewMockStatelessHandleAllocator(ctrl)
		casFileHandleAllocation.EXPECT().AsStatelessAllocator().Return(casFileHandleAllocator)
		outputPath := mock.NewMockOutputPath(ctrl)
		outputPath.EXPECT().GetChangeTracker().Return(nil).AnyTimes()
		outputPathFactory.EXPECT().StartInitialBuild(
			path.MustNewComponent("a448da900e7bd4b025ab91da2aba6244"),
			gomock.Any(),
			digest.MustNewFunction("", remoteexecution.DigestFunction_SHA256),
			gomock.Any(),
		).Return(outputPath)
		outputPath.EXPECT().FilterChildren(gomock.Any())

		args, err := anypb.New(&bazeloutputservicerev2.StartBuildArgs{
			DigestFunction: remoteexecution.DigestFunction_SHA256,
		})
		require.NoError(t, err)
		response, err := d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
			OutputBaseId:     "a448da900e7bd4b025ab91da2aba6244",
			BuildId:          "37f5dbef-b117-4fb6-bce8-5c147cb603b4",
			Args:             args,
			OutputPathPrefix: "/home/bob/bb_clientd/outputs",
			OutputPathAliases: map[string]string{
				"/home/bob/.cache/bazel/_bazel_bob/a448da900e7bd4b025ab91da2aba6244/execroot/myproject/bazel-out": ".",
			},
		})
		require.NoError(t, err)
		testutil.RequireEqualProto(t, &bazeloutputservice.StartBuildResponse{
			OutputPathSuffix: "a448da900e7bd4b025ab91da2aba6244",
		}, response)

		// Simulate the case where an I/O error occurs while
		// removing the files and directories contained within
		// the output path.
		outputPath.EXPECT().RemoveAllChildren(true).Return(status.Error(codes.Internal, "Disk on fire"))
		_, err = d.Clean(ctx, &bazeloutputservice.CleanRequest{
			OutputBaseId: "a448da900e7bd4b025ab91da2aba6244",
		})
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Disk on fire"), err)

		// A second removal attempt succeeds.
		outputPath.EXPECT().RemoveAllChildren(true)
		dHandle.EXPECT().NotifyRemoval(path.MustNewComponent("a448da900e7bd4b025ab91da2aba6244"))
		_, err = d.Clean(ctx, &bazeloutputservice.CleanRequest{
			OutputBaseId: "a448da900e7bd4b025ab91da2aba6244",
		})
		require.NoError(t, err)

		// Successive attempts should request the removal of
		// persistent state.
		outputPathFactory.EXPECT().Clean(path.MustNewComponent("a448da900e7bd4b025ab91da2aba6244"))
		_, err = d.Clean(ctx, &bazeloutputservice.CleanRequest{
			OutputBaseId: "a448da900e7bd4b025ab91da2aba6244",
		})
		require.NoError(t, err)
	})
}

func TestBazelOutputServiceDirectoryStartBuild(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	outputPathFactory := mock.NewMockOutputPathFactory(ctrl)
	bareContentAddressableStorage := mock.NewMockBlobAccess(ctrl)
	retryingContentAddressableStorage := mock.NewMockBlobAccess(ctrl)
	directoryFetcher := mock.NewMockDirectoryFetcher(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	dHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
	handleAllocator.EXPECT().New().Return(dHandleAllocation)
	dHandle := mock.NewMockStatefulDirectoryHandle(ctrl)
	dHandleAllocation.EXPECT().AsStatefulDirectory(gomock.Any()).Return(dHandle)
	d := cd_vfs.NewBazelOutputServiceDirectory(
		handleAllocator,
		outputPathFactory,
		bareContentAddressableStorage,
		retryingContentAddressableStorage,
		directoryFetcher,
		symlinkFactory,
		/* maximumMessageSizeBytes = */ 10000,
	)

	t.Run("InvalidOutputBaseID", func(t *testing.T) {
		// The output base ID must be a valid directory name.
		args, err := anypb.New(&bazeloutputservicerev2.StartBuildArgs{
			DigestFunction: remoteexecution.DigestFunction_SHA256,
		})
		require.NoError(t, err)
		_, err = d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
			OutputBaseId:     "//////",
			BuildId:          "37f5dbef-b117-4fb6-bce8-5c147cb603b4",
			Args:             args,
			OutputPathPrefix: "/home/bob/bb_clientd/outputs",
			OutputPathAliases: map[string]string{
				"/home/bob/.cache/bazel/_bazel_bob/a448da900e7bd4b025ab91da2aba6244/execroot/myproject/bazel-out": ".",
			},
		})
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Output base ID is not a valid filename"), err)
	})

	t.Run("InvalidOutputPathPrefix", func(t *testing.T) {
		// The output path prefix must be absolute.
		args, err := anypb.New(&bazeloutputservicerev2.StartBuildArgs{
			DigestFunction: remoteexecution.DigestFunction_SHA256,
		})
		require.NoError(t, err)
		_, err = d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
			OutputBaseId:     "9da951b8cb759233037166e28f7ea186",
			BuildId:          "37f5dbef-b117-4fb6-bce8-5c147cb603b4",
			Args:             args,
			OutputPathPrefix: "relative/path",
			OutputPathAliases: map[string]string{
				"/home/bob/.cache/bazel/_bazel_bob/a448da900e7bd4b025ab91da2aba6244/execroot/myproject/bazel-out": ".",
			},
		})
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Failed to resolve output path prefix: Path is relative, while an absolute path was expected"), err)
	})

	t.Run("InvalidOutputPathAliases", func(t *testing.T) {
		// Output path aliases must also be absolute.
		args, err := anypb.New(&bazeloutputservicerev2.StartBuildArgs{
			DigestFunction: remoteexecution.DigestFunction_SHA256,
		})
		require.NoError(t, err)
		_, err = d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
			OutputBaseId:     "9da951b8cb759233037166e28f7ea186",
			BuildId:          "37f5dbef-b117-4fb6-bce8-5c147cb603b4",
			Args:             args,
			OutputPathPrefix: "/home/bob/bb_clientd/outputs",
			OutputPathAliases: map[string]string{
				"relative/path": ".",
			},
		})
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Failed to resolve alias path \"relative/path\": Path is relative, while an absolute path was expected"), err)
	})

	t.Run("InvalidDigestFunction", func(t *testing.T) {
		// Digest function is not supported by this implementation.
		args, err := anypb.New(&bazeloutputservicerev2.StartBuildArgs{
			DigestFunction: remoteexecution.DigestFunction_UNKNOWN,
		})
		require.NoError(t, err)
		_, err = d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
			OutputBaseId:     "9da951b8cb759233037166e28f7ea186",
			BuildId:          "37f5dbef-b117-4fb6-bce8-5c147cb603b4",
			Args:             args,
			OutputPathPrefix: "/home/bob/bb_clientd/outputs",
			OutputPathAliases: map[string]string{
				"/home/bob/.cache/bazel/_bazel_bob/a448da900e7bd4b025ab91da2aba6244/execroot/myproject/bazel-out": ".",
			},
		})
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Unknown digest function"), err)
	})

	t.Run("InitialSuccess", func(t *testing.T) {
		// An initial successful call should create the output
		// path directory.
		casFileHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
		handleAllocator.EXPECT().New().Return(casFileHandleAllocation)
		casFileHandleAllocator := mock.NewMockStatelessHandleAllocator(ctrl)
		casFileHandleAllocation.EXPECT().AsStatelessAllocator().Return(casFileHandleAllocator)
		outputPath := mock.NewMockOutputPath(ctrl)
		outputPath.EXPECT().GetChangeTracker().Return(nil).AnyTimes()
		outputPathFactory.EXPECT().StartInitialBuild(
			path.MustNewComponent("9da951b8cb759233037166e28f7ea186"),
			gomock.Any(),
			digest.MustNewFunction("my-cluster", remoteexecution.DigestFunction_SHA256),
			gomock.Any(),
		).Return(outputPath)
		outputPath.EXPECT().FilterChildren(gomock.Any())

		initialArgs, err := anypb.New(&bazeloutputservicerev2.StartBuildArgs{
			InstanceName:   "my-cluster",
			DigestFunction: remoteexecution.DigestFunction_SHA256,
		})
		require.NoError(t, err)
		response, err := d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
			OutputBaseId:     "9da951b8cb759233037166e28f7ea186",
			BuildId:          "37f5dbef-b117-4fb6-bce8-5c147cb603b4",
			Args:             initialArgs,
			OutputPathPrefix: "/home/bob/bb_clientd/outputs",
			OutputPathAliases: map[string]string{
				"/home/bob/.cache/bazel/_bazel_bob/a448da900e7bd4b025ab91da2aba6244/execroot/myproject/bazel-out": ".",
			},
		})
		require.NoError(t, err)
		testutil.RequireEqualProto(t, &bazeloutputservice.StartBuildResponse{
			OutputPathSuffix: "9da951b8cb759233037166e28f7ea186",
		}, response)

		t.Run("FilterChildrenFailure", func(t *testing.T) {
			// Starting a second build should not create a
			// new output path directory. It should,
			// however, perform a scan against the file
			// system to remove files that are no longer
			// present remotely. Let this fail.
			outputPath.EXPECT().FilterChildren(gomock.Any()).Return(status.Error(codes.Internal, "Failed to read directory contents"))

			_, err = d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
				OutputBaseId:     "9da951b8cb759233037166e28f7ea186",
				BuildId:          "2e3fd15a-f2ae-4855-ac69-bdd4a0ef7339",
				Args:             initialArgs,
				OutputPathPrefix: "/home/bob/bb_clientd/outputs",
				OutputPathAliases: map[string]string{
					"/home/bob/.cache/bazel/_bazel_bob/a448da900e7bd4b025ab91da2aba6244/execroot/myproject/bazel-out": ".",
				},
			})
			testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to filter contents of the output path: Failed to read directory contents"), err)
		})

		t.Run("DirectoryGetContainingDigestsFailure", func(t *testing.T) {
			// Simulate the case where we can't check the
			// completeness of an uninitialized directory,
			// because its contents cannot be loaded from
			// the Content Addressable Storage.
			outputPath.EXPECT().FilterChildren(gomock.Any()).DoAndReturn(func(childFilter re_vfs.ChildFilter) error {
				child := mock.NewMockInitialContentsFetcher(ctrl)
				child.EXPECT().VirtualApply(gomock.Any()).
					Do(func(data any) {
						p := data.(*re_vfs.ApplyGetContainingDigests)
						require.NotNil(t, p.Context)
						p.Err = status.Error(codes.Unavailable, "Tree \"4fb75adebd02251c9663125582e51102\": CAS unavailable")
					}).
					Return(true)
				remover := mock.NewMockChildRemover(ctrl)
				require.False(t, childFilter(re_vfs.InitialChild{}.FromDirectory(child), remover.Call))
				return nil
			})

			_, err = d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
				OutputBaseId:     "9da951b8cb759233037166e28f7ea186",
				BuildId:          "2e3fd15a-f2ae-4855-ac69-bdd4a0ef7339",
				Args:             initialArgs,
				OutputPathPrefix: "/home/bob/bb_clientd/outputs",
				OutputPathAliases: map[string]string{
					"/home/bob/.cache/bazel/_bazel_bob/a448da900e7bd4b025ab91da2aba6244/execroot/myproject/bazel-out": ".",
				},
			})
			testutil.RequireEqualStatus(t, status.Error(codes.Unavailable, "Failed to filter contents of the output path: Tree \"4fb75adebd02251c9663125582e51102\": CAS unavailable"), err)
		})

		t.Run("DirectoryMissingAndRemoveFailure", func(t *testing.T) {
			// Simulate the case where an uninitialized
			// directory cannot be loaded, because it's
			// absent, and removing its contents locally
			// fails due to local storage errors.
			outputPath.EXPECT().FilterChildren(gomock.Any()).DoAndReturn(func(childFilter re_vfs.ChildFilter) error {
				child := mock.NewMockInitialContentsFetcher(ctrl)
				child.EXPECT().VirtualApply(gomock.Any()).
					Do(func(data any) {
						p := data.(*re_vfs.ApplyGetContainingDigests)
						p.Err = status.Error(codes.NotFound, "Tree \"4fb75adebd02251c9663125582e51102\": Object not found")
					}).
					Return(true)
				remover := mock.NewMockChildRemover(ctrl)
				remover.EXPECT().Call().Return(status.Error(codes.Internal, "Disk on fire"))
				require.False(t, childFilter(re_vfs.InitialChild{}.FromDirectory(child), remover.Call))
				return nil
			})

			_, err = d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
				OutputBaseId:     "9da951b8cb759233037166e28f7ea186",
				BuildId:          "2e3fd15a-f2ae-4855-ac69-bdd4a0ef7339",
				Args:             initialArgs,
				OutputPathPrefix: "/home/bob/bb_clientd/outputs",
				OutputPathAliases: map[string]string{
					"/home/bob/.cache/bazel/_bazel_bob/a448da900e7bd4b025ab91da2aba6244/execroot/myproject/bazel-out": ".",
				},
			})
			testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to filter contents of the output path: Failed to remove non-existent directory: Disk on fire"), err)
		})

		t.Run("InstanceNameMismatchAndRemoveFailure", func(t *testing.T) {
			// Simulate the case where a file in the output
			// path uses a different instance name. This
			// file should be removed to prevent unnecessary
			// copying of files between clusters.
			outputPath.EXPECT().FilterChildren(gomock.Any()).DoAndReturn(func(childFilter re_vfs.ChildFilter) error {
				child := mock.NewMockLinkableLeaf(ctrl)
				child.EXPECT().VirtualApply(gomock.Any()).
					Do(func(data any) {
						p := data.(*re_vfs.ApplyGetContainingDigests)
						p.ContainingDigests = digest.MustNewDigest("some-other-cluster", remoteexecution.DigestFunction_MD5, "338db227a0de09b4309e928cdbb7d40a", 42).ToSingletonSet()
					}).
					Return(true)
				remover := mock.NewMockChildRemover(ctrl)
				remover.EXPECT().Call().Return(status.Error(codes.Internal, "Disk on fire"))
				require.False(t, childFilter(re_vfs.InitialChild{}.FromLeaf(child), remover.Call))
				return nil
			})

			_, err = d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
				OutputBaseId:     "9da951b8cb759233037166e28f7ea186",
				BuildId:          "2e3fd15a-f2ae-4855-ac69-bdd4a0ef7339",
				Args:             initialArgs,
				OutputPathPrefix: "/home/bob/bb_clientd/outputs",
				OutputPathAliases: map[string]string{
					"/home/bob/.cache/bazel/_bazel_bob/a448da900e7bd4b025ab91da2aba6244/execroot/myproject/bazel-out": ".",
				},
			})
			testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to filter contents of the output path: Failed to remove file with different instance name or digest function with digest \"3-338db227a0de09b4309e928cdbb7d40a-42-some-other-cluster\": Disk on fire"), err)
		})

		t.Run("FindMissingFailure", func(t *testing.T) {
			// Successfully gathered digests of files stored
			// in the output, but failed to check for their
			// existence remotely.
			digests := digest.MustNewDigest("my-cluster", remoteexecution.DigestFunction_MD5, "338db227a0de09b4309e928cdbb7d40a", 42).ToSingletonSet()
			outputPath.EXPECT().FilterChildren(gomock.Any()).DoAndReturn(func(childFilter re_vfs.ChildFilter) error {
				child := mock.NewMockLinkableLeaf(ctrl)
				child.EXPECT().VirtualApply(gomock.Any()).
					Do(func(data any) {
						p := data.(*re_vfs.ApplyGetContainingDigests)
						p.ContainingDigests = digests
					}).
					Return(true)
				remover := mock.NewMockChildRemover(ctrl)
				require.True(t, childFilter(re_vfs.InitialChild{}.FromLeaf(child), remover.Call))
				return nil
			})
			bareContentAddressableStorage.EXPECT().FindMissing(ctx, digests).
				Return(digest.EmptySet, status.Error(codes.Unavailable, "CAS unavailable"))

			args, err := anypb.New(&bazeloutputservicerev2.StartBuildArgs{
				InstanceName:   "my-cluster",
				DigestFunction: remoteexecution.DigestFunction_MD5,
			})
			require.NoError(t, err)
			_, err = d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
				OutputBaseId:     "9da951b8cb759233037166e28f7ea186",
				BuildId:          "2e3fd15a-f2ae-4855-ac69-bdd4a0ef7339",
				Args:             args,
				OutputPathPrefix: "/home/bob/bb_clientd/outputs",
				OutputPathAliases: map[string]string{
					"/home/bob/.cache/bazel/_bazel_bob/a448da900e7bd4b025ab91da2aba6244/execroot/myproject/bazel-out": ".",
				},
			})
			testutil.RequireEqualStatus(t, status.Error(codes.Unavailable, "Failed to filter contents of the output path: Failed to find missing blobs: CAS unavailable"), err)
		})

		t.Run("RemoveFailure", func(t *testing.T) {
			// Successfully determined that a file is absent
			// remotely, but failed to remove it from local
			// storage.
			digests := digest.MustNewDigest("my-cluster", remoteexecution.DigestFunction_MD5, "338db227a0de09b4309e928cdbb7d40a", 42).ToSingletonSet()
			remover := mock.NewMockChildRemover(ctrl)
			outputPath.EXPECT().FilterChildren(gomock.Any()).DoAndReturn(func(childFilter re_vfs.ChildFilter) error {
				child := mock.NewMockLinkableLeaf(ctrl)
				child.EXPECT().VirtualApply(gomock.Any()).
					Do(func(data any) {
						p := data.(*re_vfs.ApplyGetContainingDigests)
						p.ContainingDigests = digests
					}).
					Return(true)
				require.True(t, childFilter(re_vfs.InitialChild{}.FromLeaf(child), remover.Call))
				return nil
			})
			bareContentAddressableStorage.EXPECT().FindMissing(ctx, digests).Return(digests, nil)
			remover.EXPECT().Call().Return(status.Error(codes.Internal, "Disk on fire"))

			args, err := anypb.New(&bazeloutputservicerev2.StartBuildArgs{
				InstanceName:   "my-cluster",
				DigestFunction: remoteexecution.DigestFunction_MD5,
			})
			require.NoError(t, err)
			_, err = d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
				OutputBaseId:     "9da951b8cb759233037166e28f7ea186",
				BuildId:          "2e3fd15a-f2ae-4855-ac69-bdd4a0ef7339",
				Args:             args,
				OutputPathPrefix: "/home/bob/bb_clientd/outputs",
				OutputPathAliases: map[string]string{
					"/home/bob/.cache/bazel/_bazel_bob/a448da900e7bd4b025ab91da2aba6244/execroot/myproject/bazel-out": ".",
				},
			})
			testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to filter contents of the output path: Failed to remove file with digest \"3-338db227a0de09b4309e928cdbb7d40a-42-my-cluster\": Disk on fire"), err)
		})

		t.Run("Success", func(t *testing.T) {
			remover4 := mock.NewMockChildRemover(ctrl)
			remover7 := mock.NewMockChildRemover(ctrl)
			outputPath.EXPECT().FilterChildren(gomock.Any()).DoAndReturn(func(childFilter re_vfs.ChildFilter) error {
				// Serve a file that uses a different instance
				// name. It should get removed immediately.
				child1 := mock.NewMockLinkableLeaf(ctrl)
				child1.EXPECT().VirtualApply(gomock.Any()).
					Do(func(data any) {
						p := data.(*re_vfs.ApplyGetContainingDigests)
						p.ContainingDigests = digest.MustNewDigest("other-instance-name", remoteexecution.DigestFunction_MD5, "3ec839e3d5d0af404c6dc6bf3ff7f2eb", 1).ToSingletonSet()
					}).
					Return(true)
				remover1 := mock.NewMockChildRemover(ctrl)
				remover1.EXPECT().Call()
				require.True(t, childFilter(re_vfs.InitialChild{}.FromLeaf(child1), remover1.Call))

				// Serve a file that uses a different
				// hashing algorithm. It should also get
				// removed immediately.
				child2 := mock.NewMockLinkableLeaf(ctrl)
				child2.EXPECT().VirtualApply(gomock.Any()).
					Do(func(data any) {
						p := data.(*re_vfs.ApplyGetContainingDigests)
						p.ContainingDigests = digest.MustNewDigest("my-cluster", remoteexecution.DigestFunction_SHA1, "f11999245771a5c184b62dc5380e0d8b42df67b4", 2).ToSingletonSet()
					}).
					Return(true)
				remover2 := mock.NewMockChildRemover(ctrl)
				remover2.EXPECT().Call()
				require.True(t, childFilter(re_vfs.InitialChild{}.FromLeaf(child2), remover2.Call))

				// A file which we'll later report as present.
				child3 := mock.NewMockLinkableLeaf(ctrl)
				child3.EXPECT().VirtualApply(gomock.Any()).
					Do(func(data any) {
						p := data.(*re_vfs.ApplyGetContainingDigests)
						p.ContainingDigests = digest.MustNewDigest("my-cluster", remoteexecution.DigestFunction_MD5, "a32ea15346cf1848ab49e0913ff07531", 3).ToSingletonSet()
					}).
					Return(true)
				remover3 := mock.NewMockChildRemover(ctrl)
				require.True(t, childFilter(re_vfs.InitialChild{}.FromLeaf(child3), remover3.Call))

				// A file which we'll later report as missing.
				child4 := mock.NewMockLinkableLeaf(ctrl)
				child4.EXPECT().VirtualApply(gomock.Any()).
					Do(func(data any) {
						p := data.(*re_vfs.ApplyGetContainingDigests)
						p.ContainingDigests = digest.MustNewDigest("my-cluster", remoteexecution.DigestFunction_MD5, "9435918583fd2e37882751bbc51f4085", 4).ToSingletonSet()
					}).
					Return(true)
				require.True(t, childFilter(re_vfs.InitialChild{}.FromLeaf(child4), remover4.Call))

				// A directory that no longer exists. It
				// should be removed immediately.
				child5 := mock.NewMockInitialContentsFetcher(ctrl)
				child5.EXPECT().VirtualApply(gomock.Any()).
					Do(func(data any) {
						p := data.(*re_vfs.ApplyGetContainingDigests)
						p.Err = status.Error(codes.NotFound, "Tree \"4fb75adebd02251c9663125582e51102\": Object not found")
					}).
					Return(true)
				remover5 := mock.NewMockChildRemover(ctrl)
				remover5.EXPECT().Call()
				require.True(t, childFilter(re_vfs.InitialChild{}.FromDirectory(child5), remover5.Call))

				// A directory for which all files exist.
				child6 := mock.NewMockInitialContentsFetcher(ctrl)
				child6.EXPECT().VirtualApply(gomock.Any()).
					Do(func(data any) {
						p := data.(*re_vfs.ApplyGetContainingDigests)
						p.ContainingDigests = digest.NewSetBuilder(2).
							Add(digest.MustNewDigest("my-cluster", remoteexecution.DigestFunction_MD5, "23fef0c2a3414dd562ca70e4a4717609", 5)).
							Add(digest.MustNewDigest("my-cluster", remoteexecution.DigestFunction_MD5, "a60ffc49592e5045a61a8c99f3c86b4f", 6)).
							Build()
					}).
					Return(true)
				remover6 := mock.NewMockChildRemover(ctrl)
				require.True(t, childFilter(re_vfs.InitialChild{}.FromDirectory(child6), remover6.Call))

				// A directory for which one file does not
				// exist. It should be removed later on.
				child7 := mock.NewMockInitialContentsFetcher(ctrl)
				child7.EXPECT().VirtualApply(gomock.Any()).
					Do(func(data any) {
						p := data.(*re_vfs.ApplyGetContainingDigests)
						p.ContainingDigests = digest.NewSetBuilder(2).
							Add(digest.MustNewDigest("my-cluster", remoteexecution.DigestFunction_MD5, "2c0f843d40e00603f0d71e0d11a6e045", 7)).
							Add(digest.MustNewDigest("my-cluster", remoteexecution.DigestFunction_MD5, "6b9105a7125cb9f190a3e44ab5f22663", 8)).
							Build()
					}).
					Return(true)
				require.True(t, childFilter(re_vfs.InitialChild{}.FromDirectory(child7), remover7.Call))
				return nil
			})

			// We should see a call to FindMissing() for all
			// of the files and directories that weren't
			// removed immediately. The file and directory
			// corresponding to the ones reported as missing
			// should be removed afterwards.
			bareContentAddressableStorage.EXPECT().FindMissing(
				ctx,
				digest.NewSetBuilder(6).
					Add(digest.MustNewDigest("my-cluster", remoteexecution.DigestFunction_MD5, "a32ea15346cf1848ab49e0913ff07531", 3)).
					Add(digest.MustNewDigest("my-cluster", remoteexecution.DigestFunction_MD5, "9435918583fd2e37882751bbc51f4085", 4)).
					Add(digest.MustNewDigest("my-cluster", remoteexecution.DigestFunction_MD5, "23fef0c2a3414dd562ca70e4a4717609", 5)).
					Add(digest.MustNewDigest("my-cluster", remoteexecution.DigestFunction_MD5, "a60ffc49592e5045a61a8c99f3c86b4f", 6)).
					Add(digest.MustNewDigest("my-cluster", remoteexecution.DigestFunction_MD5, "2c0f843d40e00603f0d71e0d11a6e045", 7)).
					Add(digest.MustNewDigest("my-cluster", remoteexecution.DigestFunction_MD5, "6b9105a7125cb9f190a3e44ab5f22663", 8)).
					Build(),
			).Return(
				digest.NewSetBuilder(2).
					Add(digest.MustNewDigest("my-cluster", remoteexecution.DigestFunction_MD5, "9435918583fd2e37882751bbc51f4085", 4)).
					Add(digest.MustNewDigest("my-cluster", remoteexecution.DigestFunction_MD5, "2c0f843d40e00603f0d71e0d11a6e045", 7)).
					Build(),
				nil,
			)
			remover4.EXPECT().Call()
			remover7.EXPECT().Call()

			args, err := anypb.New(&bazeloutputservicerev2.StartBuildArgs{
				InstanceName:   "my-cluster",
				DigestFunction: remoteexecution.DigestFunction_MD5,
			})
			require.NoError(t, err)
			_, err = d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
				OutputBaseId:     "9da951b8cb759233037166e28f7ea186",
				BuildId:          "2e3fd15a-f2ae-4855-ac69-bdd4a0ef7339",
				Args:             args,
				OutputPathPrefix: "/home/bob/bb_clientd/outputs",
				OutputPathAliases: map[string]string{
					"/home/bob/.cache/bazel/_bazel_bob/a448da900e7bd4b025ab91da2aba6244/execroot/myproject/bazel-out": ".",
				},
			})
			require.NoError(t, err)
		})
	})
}

func TestBazelOutputServiceDirectoryStageArtifacts(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	outputPathFactory := mock.NewMockOutputPathFactory(ctrl)
	bareContentAddressableStorage := mock.NewMockBlobAccess(ctrl)
	retryingContentAddressableStorage := mock.NewMockBlobAccess(ctrl)
	directoryFetcher := mock.NewMockDirectoryFetcher(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	dHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
	handleAllocator.EXPECT().New().Return(dHandleAllocation)
	dHandle := mock.NewMockStatefulDirectoryHandle(ctrl)
	dHandleAllocation.EXPECT().AsStatefulDirectory(gomock.Any()).Return(dHandle)
	d := cd_vfs.NewBazelOutputServiceDirectory(
		handleAllocator,
		outputPathFactory,
		bareContentAddressableStorage,
		retryingContentAddressableStorage,
		directoryFetcher,
		symlinkFactory,
		/* maximumMessageSizeBytes = */ 10000,
	)

	t.Run("InvalidBuildID", func(t *testing.T) {
		// StartBuild() should be called first.
		locator, err := anypb.New(&bazeloutputservicerev2.FileArtifactLocator{
			Digest: &remoteexecution.Digest{
				Hash:      "d0ab620af7f3e77f3adfa190d41a25ce",
				SizeBytes: 123,
			},
		})
		require.NoError(t, err)
		_, err = d.StageArtifacts(ctx, &bazeloutputservice.StageArtifactsRequest{
			BuildId: "ad778a53-48e6-4ae1-b1f5-01b84a508f5f",
			Artifacts: []*bazeloutputservice.StageArtifactsRequest_Artifact{{
				Path:    "foo.o",
				Locator: locator,
			}},
		})
		testutil.RequireEqualStatus(t, status.Error(codes.FailedPrecondition, "Build ID is not associated with any running build"), err)
	})

	// Let the remainder of the tests assume that a build is running.
	casFileHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
	handleAllocator.EXPECT().New().Return(casFileHandleAllocation)
	casFileHandleAllocator := mock.NewMockStatelessHandleAllocator(ctrl)
	casFileHandleAllocation.EXPECT().AsStatelessAllocator().Return(casFileHandleAllocator)
	outputPath := mock.NewMockOutputPath(ctrl)
	outputPath.EXPECT().GetChangeTracker().Return(nil).AnyTimes()
	outputPathFactory.EXPECT().StartInitialBuild(
		path.MustNewComponent("c6adef0d5ca1888a4aa847fb51229a8c"),
		gomock.Any(),
		digest.MustNewFunction("my-cluster", remoteexecution.DigestFunction_MD5),
		gomock.Any(),
	).Return(outputPath)
	outputPath.EXPECT().FilterChildren(gomock.Any())

	args, err := anypb.New(&bazeloutputservicerev2.StartBuildArgs{
		InstanceName:   "my-cluster",
		DigestFunction: remoteexecution.DigestFunction_MD5,
	})
	require.NoError(t, err)
	response, err := d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
		OutputBaseId:     "c6adef0d5ca1888a4aa847fb51229a8c",
		BuildId:          "ad778a53-48e6-4ae1-b1f5-01b84a508f5f",
		Args:             args,
		OutputPathPrefix: "/home/bob/bb_clientd/outputs",
		OutputPathAliases: map[string]string{
			"/home/bob/.cache/bazel/_bazel_bob/c6adef0d5ca1888a4aa847fb51229a8c/execroot/myproject/bazel-out": ".",
		},
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, &bazeloutputservice.StartBuildResponse{
		OutputPathSuffix: "c6adef0d5ca1888a4aa847fb51229a8c",
	}, response)

	t.Run("DirectoryTooBig", func(t *testing.T) {
		// We should forbid the creation of directories in the
		// output directory that are too big, as attempting to
		// access those would fail anyway.
		locator, err := anypb.New(&bazeloutputservicerev2.TreeArtifactLocator{
			TreeDigest: &remoteexecution.Digest{
				Hash:      "b2bc8901bd2dfc25e0e43f0a1eaf8758",
				SizeBytes: 9999999,
			},
		})
		response, err := d.StageArtifacts(ctx, &bazeloutputservice.StageArtifactsRequest{
			BuildId: "ad778a53-48e6-4ae1-b1f5-01b84a508f5f",
			Artifacts: []*bazeloutputservice.StageArtifactsRequest_Artifact{{
				Path:    "large_directory",
				Locator: locator,
			}},
		})
		require.NoError(t, err)
		testutil.RequireEqualProto(t, &bazeloutputservice.StageArtifactsResponse{
			Responses: []*bazeloutputservice.StageArtifactsResponse_Response{{
				Status: status.New(codes.InvalidArgument, "Directory is 9999999 bytes in size, which exceeds the permitted maximum of 10000 bytes").Proto(),
			}},
		}, response)
	})

	// The creation of actual files and directories is hard to test,
	// as the InitialChild arguments provided to CreateChildren()
	// contain objects that are hard to compare. At least provide a
	// test for the success case.

	t.Run("Success", func(t *testing.T) {
		child := mock.NewMockPrepopulatedDirectory(ctrl)
		outputPath.EXPECT().CreateAndEnterPrepopulatedDirectory(path.MustNewComponent("b")).
			Return(child, nil).Times(2)

		// Creation of "file".
		casFileHandleAllocation := mock.NewMockStatelessHandleAllocation(ctrl)
		casFileHandleAllocator.EXPECT().New(gomock.Any()).Return(casFileHandleAllocation)
		file := mock.NewMockLinkableLeaf(ctrl)
		casFileHandleAllocation.EXPECT().AsLinkableLeaf(gomock.Any()).Return(file)
		child.EXPECT().CreateChildren(map[path.Component]re_vfs.InitialChild{
			path.MustNewComponent("file"): re_vfs.InitialChild{}.FromLeaf(file),
		}, true)

		// Creation of "directory".
		child.EXPECT().CreateChildren(gomock.Any(), true)

		fileLocator, err := anypb.New(&bazeloutputservicerev2.FileArtifactLocator{
			Digest: &remoteexecution.Digest{
				Hash:      "d0ab620af7f3e77f3adfa190d41a25ce",
				SizeBytes: 123,
			},
		})
		require.NoError(t, err)
		directoryLocator, err := anypb.New(&bazeloutputservicerev2.TreeArtifactLocator{
			TreeDigest: &remoteexecution.Digest{
				Hash:      "8e1554fc1ad824a6e9180c7b145790d2",
				SizeBytes: 123,
			},
		})
		require.NoError(t, err)
		response, err := d.StageArtifacts(ctx, &bazeloutputservice.StageArtifactsRequest{
			BuildId: "ad778a53-48e6-4ae1-b1f5-01b84a508f5f",
			Artifacts: []*bazeloutputservice.StageArtifactsRequest_Artifact{
				{
					Path:    "b/file",
					Locator: fileLocator,
				},
				{
					Path:    "b/directory",
					Locator: directoryLocator,
				},
			},
		})
		require.NoError(t, err)
		testutil.RequireEqualProto(t, &bazeloutputservice.StageArtifactsResponse{
			Responses: []*bazeloutputservice.StageArtifactsResponse_Response{
				{},
				{},
			},
		}, response)
	})
}

func TestBazelOutputServiceDirectoryBatchStat(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	outputPathFactory := mock.NewMockOutputPathFactory(ctrl)
	bareContentAddressableStorage := mock.NewMockBlobAccess(ctrl)
	retryingContentAddressableStorage := mock.NewMockBlobAccess(ctrl)
	directoryFetcher := mock.NewMockDirectoryFetcher(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	dHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
	handleAllocator.EXPECT().New().Return(dHandleAllocation)
	dHandle := mock.NewMockStatefulDirectoryHandle(ctrl)
	dHandleAllocation.EXPECT().AsStatefulDirectory(gomock.Any()).Return(dHandle)
	d := cd_vfs.NewBazelOutputServiceDirectory(
		handleAllocator,
		outputPathFactory,
		bareContentAddressableStorage,
		retryingContentAddressableStorage,
		directoryFetcher,
		symlinkFactory,
		/* maximumMessageSizeBytes = */ 10000,
	)

	t.Run("InvalidBuildID", func(t *testing.T) {
		// StartBuild() should be called first.
		_, err := d.BatchStat(ctx, &bazeloutputservice.BatchStatRequest{
			BuildId: "140dbef8-1b24-4966-bb9e-8edc7fa61df8",
			Paths:   []string{"foo.o"},
		})
		testutil.RequireEqualStatus(t, status.Error(codes.FailedPrecondition, "Build ID is not associated with any running build"), err)
	})

	// Let the remainder of the tests assume that a build is running.
	casFileHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
	handleAllocator.EXPECT().New().Return(casFileHandleAllocation)
	casFileHandleAllocator := mock.NewMockStatelessHandleAllocator(ctrl)
	casFileHandleAllocation.EXPECT().AsStatelessAllocator().Return(casFileHandleAllocator)
	outputPath := mock.NewMockOutputPath(ctrl)
	outputPath.EXPECT().GetChangeTracker().Return(nil).AnyTimes()
	outputPathFactory.EXPECT().StartInitialBuild(
		path.MustNewComponent("9da951b8cb759233037166e28f7ea186"),
		gomock.Any(),
		digest.MustNewFunction("my-cluster", remoteexecution.DigestFunction_MD5),
		gomock.Any(),
	).Return(outputPath)
	outputPath.EXPECT().FilterChildren(gomock.Any())

	args, err := anypb.New(&bazeloutputservicerev2.StartBuildArgs{
		InstanceName:   "my-cluster",
		DigestFunction: remoteexecution.DigestFunction_MD5,
	})
	require.NoError(t, err)
	response, err := d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
		OutputBaseId:     "9da951b8cb759233037166e28f7ea186",
		BuildId:          "37f5dbef-b117-4fb6-bce8-5c147cb603b4",
		Args:             args,
		OutputPathPrefix: "/home/bob/bb_clientd/outputs",
		OutputPathAliases: map[string]string{
			"/home/bob/.cache/bazel/_bazel_bob/9da951b8cb759233037166e28f7ea186/execroot/myproject/bazel-out": ".",
		},
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, &bazeloutputservice.StartBuildResponse{
		OutputPathSuffix: "9da951b8cb759233037166e28f7ea186",
	}, response)

	t.Run("Noop", func(t *testing.T) {
		// Requests that don't contain any paths shouldn't cause
		// any I/O against the output path.
		_, err := d.BatchStat(ctx, &bazeloutputservice.BatchStatRequest{
			BuildId: "37f5dbef-b117-4fb6-bce8-5c147cb603b4",
		})
		require.NoError(t, err)
	})

	t.Run("OnDirectoryLookupFailure", func(t *testing.T) {
		outputPath.EXPECT().LookupChild(path.MustNewComponent("stdio")).Return(re_vfs.PrepopulatedDirectoryChild{}, status.Error(codes.Internal, "Disk failure"))

		_, err := d.BatchStat(ctx, &bazeloutputservice.BatchStatRequest{
			BuildId: "37f5dbef-b117-4fb6-bce8-5c147cb603b4",
			Paths:   []string{"stdio/printf.o"},
		})
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to resolve path \"stdio/printf.o\" beyond \".\": Disk failure"), err)
	})

	t.Run("OnTerminalLookupFailure", func(t *testing.T) {
		outputPath.EXPECT().LookupChild(path.MustNewComponent("printf.o")).Return(re_vfs.PrepopulatedDirectoryChild{}, status.Error(codes.Internal, "Disk failure"))

		_, err := d.BatchStat(ctx, &bazeloutputservice.BatchStatRequest{
			BuildId: "37f5dbef-b117-4fb6-bce8-5c147cb603b4",
			Paths:   []string{"printf.o"},
		})
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to resolve path \"printf.o\" beyond \".\": Disk failure"), err)
	})

	t.Run("OnTerminalGetBazelOutputServiceStatFailure", func(t *testing.T) {
		leaf := mock.NewMockLinkableLeaf(ctrl)
		outputPath.EXPECT().LookupChild(path.MustNewComponent("printf.o")).Return(re_vfs.PrepopulatedDirectoryChild{}.FromLeaf(leaf), nil)
		leaf.EXPECT().VirtualApply(gomock.Any()).
			Do(func(data any) {
				p := data.(*re_vfs.ApplyGetBazelOutputServiceStat)
				p.Err = status.Error(codes.Internal, "Disk failure")
			}).
			Return(true)

		_, err := d.BatchStat(ctx, &bazeloutputservice.BatchStatRequest{
			BuildId: "37f5dbef-b117-4fb6-bce8-5c147cb603b4",
			Paths:   []string{"printf.o"},
		})
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to resolve path \"printf.o\" beyond \".\": Disk failure"), err)
	})

	t.Run("Success", func(t *testing.T) {
		// Lookup of "file", pointing to directly to a file.
		leaf1 := mock.NewMockLinkableLeaf(ctrl)
		outputPath.EXPECT().LookupChild(path.MustNewComponent("file")).Return(re_vfs.PrepopulatedDirectoryChild{}.FromLeaf(leaf1), nil)
		locator, err := anypb.New(&bazeloutputservicerev2.FileArtifactLocator{
			Digest: &remoteexecution.Digest{
				Hash:      "ad17450bb18953f249532a478d2150ba",
				SizeBytes: 72,
			},
		})
		require.NoError(t, err)
		leaf1.EXPECT().VirtualApply(gomock.Any()).
			Do(func(data any) {
				p := data.(*re_vfs.ApplyGetBazelOutputServiceStat)
				p.Stat = &bazeloutputservice.BatchStatResponse_Stat{
					Type: &bazeloutputservice.BatchStatResponse_Stat_File_{
						File: &bazeloutputservice.BatchStatResponse_Stat_File{
							Locator: locator,
						},
					},
				}
			}).
			Return(true)

		// Lookup of "directory". pointing directly to a directory.
		directory1 := mock.NewMockPrepopulatedDirectory(ctrl)
		outputPath.EXPECT().LookupChild(path.MustNewComponent("directory")).Return(re_vfs.PrepopulatedDirectoryChild{}.FromDirectory(directory1), nil)

		// Lookup of "nested/symlink_internal_relative_directory",
		// being a symlink that points to a directory.
		directory2 := mock.NewMockPrepopulatedDirectory(ctrl)
		outputPath.EXPECT().LookupChild(path.MustNewComponent("nested")).Return(re_vfs.PrepopulatedDirectoryChild{}.FromDirectory(directory2), nil)
		leaf2 := mock.NewMockLinkableLeaf(ctrl)
		directory2.EXPECT().LookupChild(path.MustNewComponent("symlink_internal_relative_directory")).Return(re_vfs.PrepopulatedDirectoryChild{}.FromLeaf(leaf2), nil)
		leaf2.EXPECT().VirtualGetAttributes(gomock.Any(), re_vfs.AttributesMaskSymlinkTarget, gomock.Any()).
			Do(func(ctx context.Context, requested re_vfs.AttributesMask, attributes *re_vfs.Attributes) {
				attributes.SetSymlinkTarget(path.UNIXFormat.NewParser(".."))
			})

		// Lookup of "nested/symlink_internal_absolute_path",
		// being a symlink containing an absolute path starting
		// with the output path.
		directory3 := mock.NewMockPrepopulatedDirectory(ctrl)
		outputPath.EXPECT().LookupChild(path.MustNewComponent("nested")).Return(re_vfs.PrepopulatedDirectoryChild{}.FromDirectory(directory3), nil)
		leaf3 := mock.NewMockLinkableLeaf(ctrl)
		directory3.EXPECT().LookupChild(path.MustNewComponent("symlink_internal_absolute_path")).Return(re_vfs.PrepopulatedDirectoryChild{}.FromLeaf(leaf3), nil)
		leaf3.EXPECT().VirtualGetAttributes(gomock.Any(), re_vfs.AttributesMaskSymlinkTarget, gomock.Any()).
			Do(func(ctx context.Context, requested re_vfs.AttributesMask, attributes *re_vfs.Attributes) {
				attributes.SetSymlinkTarget(path.UNIXFormat.NewParser("/home/bob/bb_clientd/outputs/9da951b8cb759233037166e28f7ea186/hello"))
			})
		directory4 := mock.NewMockPrepopulatedDirectory(ctrl)
		outputPath.EXPECT().LookupChild(path.MustNewComponent("hello")).Return(re_vfs.PrepopulatedDirectoryChild{}.FromDirectory(directory4), nil)

		// Lookup of "nested/symlink_internal_absolute_alias",
		// being a symlink containing an absolute path starting
		// with one of the output path aliases.
		directory5 := mock.NewMockPrepopulatedDirectory(ctrl)
		outputPath.EXPECT().LookupChild(path.MustNewComponent("nested")).Return(re_vfs.PrepopulatedDirectoryChild{}.FromDirectory(directory5), nil)
		leaf4 := mock.NewMockLinkableLeaf(ctrl)
		directory5.EXPECT().LookupChild(path.MustNewComponent("symlink_internal_absolute_alias")).Return(re_vfs.PrepopulatedDirectoryChild{}.FromLeaf(leaf4), nil)
		leaf4.EXPECT().VirtualGetAttributes(gomock.Any(), re_vfs.AttributesMaskSymlinkTarget, gomock.Any()).
			Do(func(ctx context.Context, requested re_vfs.AttributesMask, attributes *re_vfs.Attributes) {
				attributes.SetSymlinkTarget(path.UNIXFormat.NewParser("/home/bob/.cache/bazel/_bazel_bob/9da951b8cb759233037166e28f7ea186/execroot/myproject/bazel-out/hello"))
			})
		directory6 := mock.NewMockPrepopulatedDirectory(ctrl)
		outputPath.EXPECT().LookupChild(path.MustNewComponent("hello")).Return(re_vfs.PrepopulatedDirectoryChild{}.FromDirectory(directory6), nil)

		// Lookup of "nested/symlink_external", being a symlink
		// containing an absolute path that doesn't start with
		// any known prefix.
		directory7 := mock.NewMockPrepopulatedDirectory(ctrl)
		outputPath.EXPECT().LookupChild(path.MustNewComponent("nested")).Return(re_vfs.PrepopulatedDirectoryChild{}.FromDirectory(directory7), nil)
		leaf5 := mock.NewMockLinkableLeaf(ctrl)
		directory7.EXPECT().LookupChild(path.MustNewComponent("symlink_external")).Return(re_vfs.PrepopulatedDirectoryChild{}.FromLeaf(leaf5), nil)
		leaf5.EXPECT().VirtualGetAttributes(gomock.Any(), re_vfs.AttributesMaskSymlinkTarget, gomock.Any()).
			Do(func(ctx context.Context, requested re_vfs.AttributesMask, attributes *re_vfs.Attributes) {
				attributes.SetSymlinkTarget(path.UNIXFormat.NewParser("/etc/passwd"))
			})

		// Lookup of "nonexistent".
		outputPath.EXPECT().LookupChild(path.MustNewComponent("nonexistent")).Return(re_vfs.PrepopulatedDirectoryChild{}, syscall.ENOENT)

		response, err := d.BatchStat(ctx, &bazeloutputservice.BatchStatRequest{
			BuildId: "37f5dbef-b117-4fb6-bce8-5c147cb603b4",
			Paths: []string{
				"file",
				"directory",
				"nested/symlink_internal_relative_directory/",
				"nested/symlink_internal_absolute_path/",
				"nested/symlink_internal_absolute_alias/",
				"nested/symlink_external/",
				"../foo",
				"/etc/passwd",
				"nonexistent",
				".",
			},
		})
		require.NoError(t, err)
		fileLocator, err := anypb.New(&bazeloutputservicerev2.FileArtifactLocator{
			Digest: &remoteexecution.Digest{
				Hash:      "ad17450bb18953f249532a478d2150ba",
				SizeBytes: 72,
			},
		})
		require.NoError(t, err)
		testutil.RequireEqualProto(t, &bazeloutputservice.BatchStatResponse{
			Responses: []*bazeloutputservice.BatchStatResponse_StatResponse{
				// "file".
				{
					Stat: &bazeloutputservice.BatchStatResponse_Stat{
						Type: &bazeloutputservice.BatchStatResponse_Stat_File_{
							File: &bazeloutputservice.BatchStatResponse_Stat_File{
								Locator: fileLocator,
							},
						},
					},
				},
				// "directory".
				{
					Stat: &bazeloutputservice.BatchStatResponse_Stat{
						Type: &bazeloutputservice.BatchStatResponse_Stat_Directory_{
							Directory: &bazeloutputservice.BatchStatResponse_Stat_Directory{},
						},
					},
				},
				// "nested/symlink_internal_relative_directory".
				{
					Stat: &bazeloutputservice.BatchStatResponse_Stat{
						Type: &bazeloutputservice.BatchStatResponse_Stat_Directory_{
							Directory: &bazeloutputservice.BatchStatResponse_Stat_Directory{},
						},
					},
				},
				// "nested/symlink_internal_absolute_path".
				{
					Stat: &bazeloutputservice.BatchStatResponse_Stat{
						Type: &bazeloutputservice.BatchStatResponse_Stat_Directory_{
							Directory: &bazeloutputservice.BatchStatResponse_Stat_Directory{},
						},
					},
				},
				// "nested/symlink_internal_absolute_alias".
				{
					Stat: &bazeloutputservice.BatchStatResponse_Stat{
						Type: &bazeloutputservice.BatchStatResponse_Stat_Directory_{
							Directory: &bazeloutputservice.BatchStatResponse_Stat_Directory{},
						},
					},
				},
				// "nested/symlink_external".
				{
					Stat: &bazeloutputservice.BatchStatResponse_Stat{},
				},
				// "../foo".
				{
					Stat: &bazeloutputservice.BatchStatResponse_Stat{},
				},
				// "/etc/passwd".
				{
					Stat: &bazeloutputservice.BatchStatResponse_Stat{},
				},
				// "nonexistent".
				{},
				// ".".
				{
					Stat: &bazeloutputservice.BatchStatResponse_Stat{
						Type: &bazeloutputservice.BatchStatResponse_Stat_Directory_{
							Directory: &bazeloutputservice.BatchStatResponse_Stat_Directory{},
						},
					},
				},
			},
		}, response)
	})
}

func TestBazelOutputServiceDirectoryVirtualLookup(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	outputPathFactory := mock.NewMockOutputPathFactory(ctrl)
	bareContentAddressableStorage := mock.NewMockBlobAccess(ctrl)
	retryingContentAddressableStorage := mock.NewMockBlobAccess(ctrl)
	directoryFetcher := mock.NewMockDirectoryFetcher(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	dHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
	handleAllocator.EXPECT().New().Return(dHandleAllocation)
	dHandle := mock.NewMockStatefulDirectoryHandle(ctrl)
	dHandleAllocation.EXPECT().AsStatefulDirectory(gomock.Any()).Return(dHandle)
	d := cd_vfs.NewBazelOutputServiceDirectory(
		handleAllocator,
		outputPathFactory,
		bareContentAddressableStorage,
		retryingContentAddressableStorage,
		directoryFetcher,
		symlinkFactory,
		/* maximumMessageSizeBytes = */ 10000,
	)

	// No output paths exist, so VirtualLookup() should always fail.
	var out1 re_vfs.Attributes
	_, s := d.VirtualLookup(ctx, path.MustNewComponent("eda09135e50ff6e877fe5f8136ddc759"), 0, &out1)
	require.Equal(t, re_vfs.StatusErrNoEnt, s)

	// Create an output path.
	casFileHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
	handleAllocator.EXPECT().New().Return(casFileHandleAllocation)
	casFileHandleAllocator := mock.NewMockStatelessHandleAllocator(ctrl)
	casFileHandleAllocation.EXPECT().AsStatelessAllocator().Return(casFileHandleAllocator)
	outputPath := mock.NewMockOutputPath(ctrl)
	outputPath.EXPECT().GetChangeTracker().Return(nil).AnyTimes()
	outputPathFactory.EXPECT().StartInitialBuild(
		path.MustNewComponent("eaf1d65b7ab802934e6b57d0e14b3f30"),
		gomock.Any(),
		digest.MustNewFunction("", remoteexecution.DigestFunction_MD5),
		gomock.Any(),
	).Return(outputPath)
	outputPath.EXPECT().FilterChildren(gomock.Any())

	args, err := anypb.New(&bazeloutputservicerev2.StartBuildArgs{
		DigestFunction: remoteexecution.DigestFunction_MD5,
	})
	require.NoError(t, err)
	response, err := d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
		OutputBaseId:     "eaf1d65b7ab802934e6b57d0e14b3f30",
		BuildId:          "2840d789-16ff-4fe4-9639-3245f9bb9106",
		Args:             args,
		OutputPathPrefix: "/home/bob/bb_clientd/outputs",
		OutputPathAliases: map[string]string{
			"/home/bob/.cache/bazel/_bazel_bob/eaf1d65b7ab802934e6b57d0e14b3f30/execroot/myproject/bazel-out": ".",
		},
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, &bazeloutputservice.StartBuildResponse{
		OutputPathSuffix: "eaf1d65b7ab802934e6b57d0e14b3f30",
	}, response)

	outputPath.EXPECT().VirtualGetAttributes(
		ctx,
		re_vfs.AttributesMaskInodeNumber,
		gomock.Any(),
	).Do(func(ctx context.Context, requested re_vfs.AttributesMask, out *re_vfs.Attributes) {
		out.SetInodeNumber(101)
	})

	// Call VirtualLookup() again. It should now succeed.
	var out2 re_vfs.Attributes
	child, s := d.VirtualLookup(ctx, path.MustNewComponent("eaf1d65b7ab802934e6b57d0e14b3f30"), re_vfs.AttributesMaskInodeNumber, &out2)
	require.Equal(t, re_vfs.StatusOK, s)
	require.Equal(t, re_vfs.DirectoryChild{}.FromDirectory(outputPath), child)
	require.Equal(t, *(&re_vfs.Attributes{}).SetInodeNumber(101), out2)

	// Remove the output path.
	outputPath.EXPECT().RemoveAllChildren(true)
	dHandle.EXPECT().NotifyRemoval(path.MustNewComponent("eaf1d65b7ab802934e6b57d0e14b3f30"))

	_, err = d.Clean(ctx, &bazeloutputservice.CleanRequest{
		OutputBaseId: "eaf1d65b7ab802934e6b57d0e14b3f30",
	})
	require.NoError(t, err)

	// VirtualLookup() should fail once again.
	var out3 re_vfs.Attributes
	_, s = d.VirtualLookup(ctx, path.MustNewComponent("eda09135e50ff6e877fe5f8136ddc759"), 0, &out3)
	require.Equal(t, re_vfs.StatusErrNoEnt, s)
}

func TestBazelOutputServiceDirectoryVirtualReadDir(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	outputPathFactory := mock.NewMockOutputPathFactory(ctrl)
	bareContentAddressableStorage := mock.NewMockBlobAccess(ctrl)
	retryingContentAddressableStorage := mock.NewMockBlobAccess(ctrl)
	directoryFetcher := mock.NewMockDirectoryFetcher(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	dHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
	handleAllocator.EXPECT().New().Return(dHandleAllocation)
	dHandle := mock.NewMockStatefulDirectoryHandle(ctrl)
	dHandleAllocation.EXPECT().AsStatefulDirectory(gomock.Any()).Return(dHandle)
	d := cd_vfs.NewBazelOutputServiceDirectory(
		handleAllocator,
		outputPathFactory,
		bareContentAddressableStorage,
		retryingContentAddressableStorage,
		directoryFetcher,
		symlinkFactory,
		/* maximumMessageSizeBytes = */ 10000,
	)

	t.Run("InitialState", func(t *testing.T) {
		// The directory should initially be empty.
		reporter := mock.NewMockDirectoryEntryReporter(ctrl)

		require.Equal(
			t,
			re_vfs.StatusOK,
			d.VirtualReadDir(ctx, 0, re_vfs.AttributesMaskInodeNumber, reporter),
		)
	})

	// Create two output paths.
	casFileHandleAllocation1 := mock.NewMockStatefulHandleAllocation(ctrl)
	handleAllocator.EXPECT().New().Return(casFileHandleAllocation1)
	casFileHandleAllocator1 := mock.NewMockStatelessHandleAllocator(ctrl)
	casFileHandleAllocation1.EXPECT().AsStatelessAllocator().Return(casFileHandleAllocator1)
	outputPath1 := mock.NewMockOutputPath(ctrl)
	outputPath1.EXPECT().GetChangeTracker().Return(nil).AnyTimes()
	outputPathFactory.EXPECT().StartInitialBuild(
		path.MustNewComponent("83f3e6ff93a5403cbfb14682d8165968"),
		gomock.Any(),
		digest.MustNewFunction("", remoteexecution.DigestFunction_MD5),
		gomock.Any(),
	).Return(outputPath1)
	outputPath1.EXPECT().FilterChildren(gomock.Any())

	args, err := anypb.New(&bazeloutputservicerev2.StartBuildArgs{
		DigestFunction: remoteexecution.DigestFunction_MD5,
	})
	require.NoError(t, err)
	response, err := d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
		OutputBaseId:     "83f3e6ff93a5403cbfb14682d8165968",
		BuildId:          "2b2b974f-ed53-40f0-a75a-422c09ba8be8",
		Args:             args,
		OutputPathPrefix: "/home/bob/bb_clientd/outputs",
		OutputPathAliases: map[string]string{
			"/home/bob/.cache/bazel/_bazel_bob/83f3e6ff93a5403cbfb14682d8165968/execroot/project1/bazel-out": ".",
		},
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, &bazeloutputservice.StartBuildResponse{
		OutputPathSuffix: "83f3e6ff93a5403cbfb14682d8165968",
	}, response)

	casFileHandleAllocation2 := mock.NewMockStatefulHandleAllocation(ctrl)
	handleAllocator.EXPECT().New().Return(casFileHandleAllocation2)
	casFileHandleAllocator2 := mock.NewMockStatelessHandleAllocator(ctrl)
	casFileHandleAllocation2.EXPECT().AsStatelessAllocator().Return(casFileHandleAllocator2)
	outputPath2 := mock.NewMockOutputPath(ctrl)
	outputPath2.EXPECT().GetChangeTracker().Return(nil).AnyTimes()
	outputPathFactory.EXPECT().StartInitialBuild(
		path.MustNewComponent("d4b145a6191c6d8d037d13986274d08d"),
		gomock.Any(),
		digest.MustNewFunction("", remoteexecution.DigestFunction_MD5),
		gomock.Any(),
	).Return(outputPath2)
	outputPath2.EXPECT().FilterChildren(gomock.Any())

	response, err = d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
		OutputBaseId:     "d4b145a6191c6d8d037d13986274d08d",
		BuildId:          "2f941206-fb17-460a-a779-10c621bc0d19",
		Args:             args,
		OutputPathPrefix: "/home/bob/bb_clientd/outputs",
		OutputPathAliases: map[string]string{
			"/home/bob/.cache/bazel/_bazel_bob/d4b145a6191c6d8d037d13986274d08d/execroot/project2/bazel-out": ".",
		},
	})
	require.NoError(t, err)
	testutil.RequireEqualProto(t, &bazeloutputservice.StartBuildResponse{
		OutputPathSuffix: "d4b145a6191c6d8d037d13986274d08d",
	}, response)

	t.Run("FromStart", func(t *testing.T) {
		// The directory listing should contain both output paths.
		reporter := mock.NewMockDirectoryEntryReporter(ctrl)
		outputPath1.EXPECT().VirtualGetAttributes(
			ctx,
			re_vfs.AttributesMaskInodeNumber,
			gomock.Any(),
		).Do(func(ctx context.Context, requested re_vfs.AttributesMask, out *re_vfs.Attributes) {
			out.SetInodeNumber(101)
		})
		reporter.EXPECT().ReportEntry(
			uint64(1),
			path.MustNewComponent("83f3e6ff93a5403cbfb14682d8165968"),
			re_vfs.DirectoryChild{}.FromDirectory(outputPath1),
			(&re_vfs.Attributes{}).SetInodeNumber(101),
		).Return(true)
		outputPath2.EXPECT().VirtualGetAttributes(
			ctx,
			re_vfs.AttributesMaskInodeNumber,
			gomock.Any(),
		).Do(func(ctx context.Context, requested re_vfs.AttributesMask, out *re_vfs.Attributes) {
			out.SetInodeNumber(102)
		})
		reporter.EXPECT().ReportEntry(
			uint64(2),
			path.MustNewComponent("d4b145a6191c6d8d037d13986274d08d"),
			re_vfs.DirectoryChild{}.FromDirectory(outputPath1),
			(&re_vfs.Attributes{}).SetInodeNumber(102),
		).Return(true)

		require.Equal(
			t,
			re_vfs.StatusOK,
			d.VirtualReadDir(ctx, 0, re_vfs.AttributesMaskInodeNumber, reporter),
		)
	})

	t.Run("Partial", func(t *testing.T) {
		reporter := mock.NewMockDirectoryEntryReporter(ctrl)
		outputPath2.EXPECT().VirtualGetAttributes(
			ctx,
			re_vfs.AttributesMaskInodeNumber,
			gomock.Any(),
		).Do(func(ctx context.Context, requested re_vfs.AttributesMask, out *re_vfs.Attributes) {
			out.SetInodeNumber(102)
		})
		reporter.EXPECT().ReportEntry(
			uint64(2),
			path.MustNewComponent("d4b145a6191c6d8d037d13986274d08d"),
			re_vfs.DirectoryChild{}.FromDirectory(outputPath1),
			(&re_vfs.Attributes{}).SetInodeNumber(102),
		).Return(true)

		require.Equal(
			t,
			re_vfs.StatusOK,
			d.VirtualReadDir(ctx, 1, re_vfs.AttributesMaskInodeNumber, reporter),
		)
	})

	t.Run("AtEOF", func(t *testing.T) {
		reporter := mock.NewMockDirectoryEntryReporter(ctrl)
		require.Equal(
			t,
			re_vfs.StatusOK,
			d.VirtualReadDir(ctx, 2, re_vfs.AttributesMaskInodeNumber, reporter),
		)
	})

	t.Run("BeyondEOF", func(t *testing.T) {
		reporter := mock.NewMockDirectoryEntryReporter(ctrl)
		require.Equal(
			t,
			re_vfs.StatusOK,
			d.VirtualReadDir(ctx, 3, re_vfs.AttributesMaskInodeNumber, reporter),
		)
	})

	// Remove all output paths.
	outputPath1.EXPECT().RemoveAllChildren(true)
	dHandle.EXPECT().NotifyRemoval(path.MustNewComponent("83f3e6ff93a5403cbfb14682d8165968"))
	_, err = d.Clean(ctx, &bazeloutputservice.CleanRequest{
		OutputBaseId: "83f3e6ff93a5403cbfb14682d8165968",
	})
	require.NoError(t, err)

	outputPath2.EXPECT().RemoveAllChildren(true)
	dHandle.EXPECT().NotifyRemoval(path.MustNewComponent("d4b145a6191c6d8d037d13986274d08d"))
	_, err = d.Clean(ctx, &bazeloutputservice.CleanRequest{
		OutputBaseId: "d4b145a6191c6d8d037d13986274d08d",
	})
	require.NoError(t, err)

	t.Run("AfterClean", func(t *testing.T) {
		reporter := mock.NewMockDirectoryEntryReporter(ctrl)

		require.Equal(
			t,
			re_vfs.StatusOK,
			d.VirtualReadDir(ctx, 0, re_vfs.AttributesMaskInodeNumber, reporter),
		)
	})
}

func TestBazelOutputServiceDirectoryLifecycleContention(t *testing.T) {
	for _, phase := range []string{"Restore", "Filter", "Finalize", "Clean", "UnopenedClean"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctrl, ctx := gomock.WithContext(context.Background(), t)
				handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
				outputPathFactory := mock.NewMockOutputPathFactory(ctrl)
				dHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
				handleAllocator.EXPECT().New().Return(dHandleAllocation)
				dHandle := mock.NewMockStatefulDirectoryHandle(ctrl)
				dHandleAllocation.EXPECT().AsStatefulDirectory(gomock.Any()).Return(dHandle)
				d := cd_vfs.NewBazelOutputServiceDirectory(
					handleAllocator,
					outputPathFactory,
					mock.NewMockBlobAccess(ctrl),
					mock.NewMockBlobAccess(ctrl),
					mock.NewMockDirectoryFetcher(ctrl),
					mock.NewMockSymlinkFactory(ctrl),
					10000,
				)

				casFileHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
				handleAllocator.EXPECT().New().Return(casFileHandleAllocation).AnyTimes()
				casFileHandleAllocation.EXPECT().AsStatelessAllocator().Return(mock.NewMockStatelessHandleAllocator(ctrl)).AnyTimes()
				digestFunction := digest.MustNewFunction("", remoteexecution.DigestFunction_SHA256)
				args, err := anypb.New(&bazeloutputservicerev2.StartBuildArgs{
					DigestFunction: remoteexecution.DigestFunction_SHA256,
				})
				require.NoError(t, err)
				startBuild := func(ctx context.Context, baseID, buildID string) error {
					_, err := d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
						OutputBaseId:     baseID,
						BuildId:          buildID,
						Args:             args,
						OutputPathPrefix: "/outputs",
					})
					return err
				}

				entered, resume := make(chan struct{}), make(chan struct{})
				block := func() {
					close(entered)
					<-resume
				}
				outputPath := mock.NewMockOutputPath(ctrl)
				outputPath.EXPECT().GetChangeTracker().Return(nil).AnyTimes()
				if phase != "UnopenedClean" {
					restore := outputPathFactory.EXPECT().StartInitialBuild(path.MustNewComponent("base"), gomock.Any(), digestFunction, gomock.Any()).Return(outputPath)
					filter := outputPath.EXPECT().FilterChildren(gomock.Any())
					if phase == "Restore" {
						restore.Do(func(path.Component, re_vfs.CASFileFactory, digest.Function, util.ErrorLogger) { block() })
					} else if phase == "Filter" {
						filter.Do(func(re_vfs.ChildFilter) { block() })
					} else {
						require.NoError(t, startBuild(ctx, "base", "build"))
					}
				}

				var operation func() error
				switch phase {
				case "Restore", "Filter":
					operation = func() error { return startBuild(ctx, "base", "build") }
				case "Finalize":
					outputPath.EXPECT().FinalizeBuild(ctx, digestFunction).Do(func(context.Context, digest.Function) { block() })
					operation = func() error {
						_, err := d.FinalizeBuild(ctx, &bazeloutputservice.FinalizeBuildRequest{BuildId: "build"})
						return err
					}
				case "Clean", "UnopenedClean":
					if phase == "Clean" {
						outputPath.EXPECT().RemoveAllChildren(true).Do(func(bool) { block() })
						dHandle.EXPECT().NotifyRemoval(path.MustNewComponent("base"))
					} else {
						outputPathFactory.EXPECT().Clean(path.MustNewComponent("base")).Do(func(path.Component) { block() })
					}
					operation = func() error {
						_, err := d.Clean(ctx, &bazeloutputservice.CleanRequest{OutputBaseId: "base"})
						return err
					}
				}
				done := make(chan error, 1)
				go func() { done <- operation() }()
				<-entered

				// New stage/stat calls fail immediately while a lifecycle call
				// owns the base. Finalization unregisters its build first.
				if phase != "Restore" && phase != "UnopenedClean" {
					expected := status.Error(codes.FailedPrecondition, "Output base is currently finalizing a build or getting cleaned")
					if phase == "Finalize" {
						expected = status.Error(codes.FailedPrecondition, "Build ID is not associated with any running build")
					}
					_, err = d.StageArtifacts(ctx, &bazeloutputservice.StageArtifactsRequest{BuildId: "build"})
					testutil.RequireEqualStatus(t, expected, err)
					_, err = d.BatchStat(ctx, &bazeloutputservice.BatchStatRequest{BuildId: "build"})
					testutil.RequireEqualStatus(t, expected, err)
				}

				// Every RPC on another base can finish while this one is busy.
				otherPath := mock.NewMockOutputPath(ctrl)
				otherPath.EXPECT().GetChangeTracker().Return(nil).AnyTimes()
				outputPathFactory.EXPECT().StartInitialBuild(path.MustNewComponent("other"), gomock.Any(), digestFunction, gomock.Any()).Return(otherPath)
				otherPath.EXPECT().FilterChildren(gomock.Any())
				require.NoError(t, startBuild(ctx, "other", "other-build"))
				_, err = d.StageArtifacts(ctx, &bazeloutputservice.StageArtifactsRequest{BuildId: "other-build"})
				require.NoError(t, err)
				_, err = d.BatchStat(ctx, &bazeloutputservice.BatchStatRequest{BuildId: "other-build"})
				require.NoError(t, err)
				otherPath.EXPECT().FinalizeBuild(ctx, digestFunction)
				_, err = d.FinalizeBuild(ctx, &bazeloutputservice.FinalizeBuildRequest{BuildId: "other-build"})
				require.NoError(t, err)
				otherPath.EXPECT().RemoveAllChildren(true)
				dHandle.EXPECT().NotifyRemoval(path.MustNewComponent("other"))
				_, err = d.Clean(ctx, &bazeloutputservice.CleanRequest{OutputBaseId: "other"})
				require.NoError(t, err)

				// Same-base lifecycle calls wait, and cancellation releases only
				// the waiter, not the operation that owns the base.
				waitCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				canceled := make(chan error, 3)
				go func() { canceled <- startBuild(waitCtx, "base", "canceled-build") }()
				go func() {
					_, err := d.Clean(waitCtx, &bazeloutputservice.CleanRequest{OutputBaseId: "base"})
					canceled <- err
				}()
				waiters := 2
				if phase == "Filter" || phase == "Clean" {
					waiters++
					go func() {
						_, err := d.FinalizeBuild(waitCtx, &bazeloutputservice.FinalizeBuildRequest{BuildId: "build"})
						canceled <- err
					}()
				}
				synctest.Wait()
				require.Len(t, canceled, 0)
				cancel()
				for range waiters {
					require.Equal(t, codes.Canceled, status.Code(<-canceled))
				}
				require.Len(t, done, 0)

				if phase == "Finalize" {
					deadlineCtx, cancel := context.WithTimeout(ctx, time.Second)
					defer cancel()
					_, err := d.Clean(deadlineCtx, &bazeloutputservice.CleanRequest{OutputBaseId: "base"})
					require.Equal(t, codes.DeadlineExceeded, status.Code(err))
				}

				// A finalizer already waiting on a removed build must not
				// finalize the next build, even if that build wins the race.
				// Once finalization has unregistered the build, a duplicate
				// FinalizeBuild() succeeds without waiting.
				var finalized chan error
				if phase == "Finalize" || phase == "Clean" {
					finalized = make(chan error, 1)
					go func() {
						_, err := d.FinalizeBuild(ctx, &bazeloutputservice.FinalizeBuildRequest{BuildId: "build"})
						finalized <- err
					}()
				}
				if phase == "Clean" || phase == "UnopenedClean" {
					outputPathFactory.EXPECT().StartInitialBuild(path.MustNewComponent("base"), gomock.Any(), digestFunction, gomock.Any()).Return(outputPath)
				}
				outputPath.EXPECT().FilterChildren(gomock.Any())
				started := make(chan error, 1)
				go func() { started <- startBuild(ctx, "base", "next-build") }()
				synctest.Wait()
				require.Len(t, started, 0)
				if phase == "Finalize" {
					require.NoError(t, <-finalized)
					finalized = nil
				} else {
					require.Len(t, finalized, 0, "FinalizeBuild must wait for the busy base")
				}

				close(resume)
				require.NoError(t, <-done)
				require.NoError(t, <-started)
				if finalized != nil {
					require.NoError(t, <-finalized)
				}
				_, err = d.BatchStat(ctx, &bazeloutputservice.BatchStatRequest{BuildId: "build"})
				require.Equal(t, codes.FailedPrecondition, status.Code(err))
				_, err = d.StageArtifacts(ctx, &bazeloutputservice.StageArtifactsRequest{BuildId: "next-build"})
				require.NoError(t, err)
				_, err = d.BatchStat(ctx, &bazeloutputservice.BatchStatRequest{BuildId: "next-build"})
				require.NoError(t, err)
				_, err = d.FinalizeBuild(ctx, &bazeloutputservice.FinalizeBuildRequest{BuildId: "build"})
				require.NoError(t, err)
			})
		})
	}
}

func TestBazelOutputServiceDirectoryInitialOutputPathContents(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	outputPathFactory := mock.NewMockOutputPathFactory(ctrl)
	dHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
	handleAllocator.EXPECT().New().Return(dHandleAllocation)
	dHandle := mock.NewMockStatefulDirectoryHandle(ctrl)
	dHandleAllocation.EXPECT().AsStatefulDirectory(gomock.Any()).Return(dHandle)
	d := cd_vfs.NewBazelOutputServiceDirectory(
		handleAllocator,
		outputPathFactory,
		mock.NewMockBlobAccess(ctrl),
		mock.NewMockBlobAccess(ctrl),
		mock.NewMockDirectoryFetcher(ctrl),
		mock.NewMockSymlinkFactory(ctrl),
		/* maximumMessageSizeBytes = */ 10000,
	)

	casFileHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
	handleAllocator.EXPECT().New().Return(casFileHandleAllocation)
	casFileHandleAllocation.EXPECT().AsStatelessAllocator().Return(mock.NewMockStatelessHandleAllocator(ctrl))
	outputPath := mock.NewMockOutputPath(ctrl)
	tracker := cd_vfs.NewOutputPathChangeTracker()
	outputPath.EXPECT().GetChangeTracker().Return(tracker).AnyTimes()
	digestFunction := digest.MustNewFunction("my-cluster", remoteexecution.DigestFunction_SHA256)
	outputPathFactory.EXPECT().StartInitialBuild(
		path.MustNewComponent("9da951b8cb759233037166e28f7ea186"),
		gomock.Any(),
		digestFunction,
		gomock.Any(),
	).Return(outputPath)

	args, err := anypb.New(&bazeloutputservicerev2.StartBuildArgs{
		InstanceName:   "my-cluster",
		DigestFunction: remoteexecution.DigestFunction_SHA256,
	})
	require.NoError(t, err)
	startBuild := func(buildID string) *bazeloutputservice.StartBuildResponse {
		outputPath.EXPECT().FilterChildren(gomock.Any())
		response, err := d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
			OutputBaseId:     "9da951b8cb759233037166e28f7ea186",
			BuildId:          buildID,
			Args:             args,
			OutputPathPrefix: "/home/bob/bb_clientd/outputs",
			OutputPathAliases: map[string]string{
				"/home/bob/.cache/bazel/_bazel_bob/a448da900e7bd4b025ab91da2aba6244/execroot/myproject/bazel-out": ".",
			},
		})
		require.NoError(t, err)
		return response
	}
	finalizeBuild := func(buildID string) {
		outputPath.EXPECT().FinalizeBuild(gomock.Any(), digestFunction)
		_, err := d.FinalizeBuild(ctx, &bazeloutputservice.FinalizeBuildRequest{BuildId: buildID})
		require.NoError(t, err)
	}
	unchangedSince := func(buildID string) *bazeloutputservice.StartBuildResponse {
		return &bazeloutputservice.StartBuildResponse{
			OutputPathSuffix: "9da951b8cb759233037166e28f7ea186",
			InitialOutputPathContents: &bazeloutputservice.InitialOutputPathContents{
				BuildId: buildID,
			},
		}
	}
	unknown := &bazeloutputservice.StartBuildResponse{
		OutputPathSuffix: "9da951b8cb759233037166e28f7ea186",
	}

	// A new output path is not based on a previous build.
	testutil.RequireEqualProto(t, unknown, startBuild("build1"))
	finalizeBuild("build1")

	// Nothing changed since build1 was finalized.
	testutil.RequireEqualProto(t, unchangedSince("build1"), startBuild("build2"))
	finalizeBuild("build2")

	// Something changed since build2 was finalized.
	directory := mock.NewMockPrepopulatedDirectory(ctrl)
	leaf := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	tracker.EntryAdded(directory, path.MustNewComponent("file"), re_vfs.PrepopulatedDirectoryChild{}.FromLeaf(leaf), re_vfs.EntryCreated)
	testutil.RequireEqualProto(t, unknown, startBuild("build3"))

	// build3 was never finalized, so nothing can be reported.
	testutil.RequireEqualProto(t, unknown, startBuild("build4"))
	finalizeBuild("build4")
	testutil.RequireEqualProto(t, unchangedSince("build4"), startBuild("build5"))

	// A file that existed when build5 started is removed during
	// it and never finalized again, so the results of build5 are
	// not reported either.
	tracker.EntryRemoved(directory, path.MustNewComponent("file"), re_vfs.PrepopulatedDirectoryChild{}.FromLeaf(leaf), false)
	finalizeBuild("build5")
	testutil.RequireEqualProto(t, unknown, startBuild("build6"))

	// The same, but now Bazel finalizes the file it recreated in
	// its place, so the results of build6 are reported.
	tracker.EntryRemoved(outputPath, path.MustNewComponent("file"), re_vfs.PrepopulatedDirectoryChild{}.FromLeaf(leaf), false)
	recreated := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	outputPath.EXPECT().LookupChild(path.MustNewComponent("file")).
		Return(re_vfs.PrepopulatedDirectoryChild{}.FromLeaf(recreated), nil).
		Times(3)
	_, err = d.FinalizeArtifacts(ctx, &bazeloutputservice.FinalizeArtifactsRequest{
		BuildId:   "build6",
		Artifacts: []*bazeloutputservice.FinalizeArtifactsRequest_Artifact{{Path: "file"}},
	})
	require.NoError(t, err)
	finalizeBuild("build6")
	testutil.RequireEqualProto(t, unchangedSince("build6"), startBuild("build7"))
}

func TestBazelOutputServiceDirectoryInitialOutputPathContentsEvictedTreeArtifact(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// A real in-memory output path, so that the change count is
	// the one StartBuild() uses in practice.
	handleAllocator := re_vfs.NewNFSHandleAllocator(random.NewFastSingleThreadedGenerator())
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	directoryFetcher := mock.NewMockDirectoryFetcher(ctrl)
	d := cd_vfs.NewBazelOutputServiceDirectory(
		handleAllocator,
		cd_vfs.NewInMemoryOutputPathFactory(mock.NewMockFilePool(ctrl), symlinkFactory, handleAllocator, sort.Sort, clock.SystemClock),
		mock.NewMockBlobAccess(ctrl),
		mock.NewMockBlobAccess(ctrl),
		directoryFetcher,
		symlinkFactory,
		/* maximumTreeSizeBytes = */ 10000,
	)
	args, err := anypb.New(&bazeloutputservicerev2.StartBuildArgs{
		DigestFunction: remoteexecution.DigestFunction_SHA256,
	})
	require.NoError(t, err)
	startBuild := func(buildID string) *bazeloutputservice.StartBuildResponse {
		response, err := d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
			OutputBaseId:      "9da951b8cb759233037166e28f7ea186",
			BuildId:           buildID,
			Args:              args,
			OutputPathPrefix:  "/home/bob/bb_clientd/outputs",
			OutputPathAliases: map[string]string{"/home/bob/.cache/bazel/_bazel_bob/9da951b8cb759233037166e28f7ea186/execroot/myproject/bazel-out": "."},
		})
		require.NoError(t, err)
		return response
	}

	// The first build stages a tree artifact from the CAS. Nothing
	// lists its contents, so they are never loaded.
	require.Nil(t, startBuild("build1").InitialOutputPathContents)
	locator, err := anypb.New(&bazeloutputservicerev2.TreeArtifactLocator{
		TreeDigest: &remoteexecution.Digest{Hash: "8b1a9953c4611296a827abf8c47804d7e6c49c6b2b5f4b2c1d6a6f5e4d3c2b1a", SizeBytes: 100},
	})
	require.NoError(t, err)
	stageResponse, err := d.StageArtifacts(ctx, &bazeloutputservice.StageArtifactsRequest{
		BuildId:   "build1",
		Artifacts: []*bazeloutputservice.StageArtifactsRequest_Artifact{{Path: "bin/tree", Locator: locator}},
	})
	require.NoError(t, err)
	require.Len(t, stageResponse.Responses, 1)
	require.Nil(t, stageResponse.Responses[0].Status)
	_, err = d.FinalizeBuild(ctx, &bazeloutputservice.FinalizeBuildRequest{BuildId: "build1", BuildSuccessful: true})
	require.NoError(t, err)

	// Before the next build, the Tree is evicted from the CAS, so
	// StartBuild() empties the tree artifact. The output path no
	// longer holds the results of the first build.
	directoryFetcher.EXPECT().GetTreeRootDirectory(gomock.Any(), gomock.Any()).
		Return(nil, status.Error(codes.NotFound, "Tree evicted"))
	require.Nil(t, startBuild("build2").InitialOutputPathContents)
}

// hookOutputPathFactory creates output paths that call a function after
// finalizing a build, so that tests can change them at that point.
type hookOutputPathFactory struct {
	cd_vfs.OutputPathFactory
	path       cd_vfs.OutputPath
	onFinalize func(cd_vfs.OutputPath)
}

func (f *hookOutputPathFactory) StartInitialBuild(outputBaseID path.Component, casFileFactory re_vfs.CASFileFactory, digestFunction digest.Function, errorLogger util.ErrorLogger) cd_vfs.OutputPath {
	f.path = &hookOutputPath{OutputPath: f.OutputPathFactory.StartInitialBuild(outputBaseID, casFileFactory, digestFunction, errorLogger), factory: f}
	return f.path
}

type hookOutputPath struct {
	cd_vfs.OutputPath
	factory *hookOutputPathFactory
}

func (op *hookOutputPath) FinalizeBuild(ctx context.Context, digestFunction digest.Function) {
	op.OutputPath.FinalizeBuild(ctx, digestFunction)
	if op.factory.onFinalize != nil {
		op.factory.onFinalize(op.OutputPath)
	}
}

func TestBazelOutputServiceDirectoryInitialOutputPathContentsChanges(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	handleAllocator := re_vfs.NewNFSHandleAllocator(random.NewFastSingleThreadedGenerator())
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	factory := &hookOutputPathFactory{
		OutputPathFactory: cd_vfs.NewInMemoryOutputPathFactory(mock.NewMockFilePool(ctrl), symlinkFactory, handleAllocator, sort.Sort, clock.SystemClock),
	}
	d := cd_vfs.NewBazelOutputServiceDirectory(
		handleAllocator,
		factory,
		mock.NewMockBlobAccess(ctrl),
		mock.NewMockBlobAccess(ctrl),
		mock.NewMockDirectoryFetcher(ctrl),
		symlinkFactory,
		/* maximumTreeSizeBytes = */ 10000,
	)
	args, err := anypb.New(&bazeloutputservicerev2.StartBuildArgs{
		DigestFunction: remoteexecution.DigestFunction_SHA256,
	})
	require.NoError(t, err)
	startBuild := func(buildID string) *bazeloutputservice.InitialOutputPathContents {
		response, err := d.StartBuild(ctx, &bazeloutputservice.StartBuildRequest{
			OutputBaseId:      "9da951b8cb759233037166e28f7ea186",
			BuildId:           buildID,
			Args:              args,
			OutputPathPrefix:  "/home/bob/bb_clientd/outputs",
			OutputPathAliases: map[string]string{"/home/bob/.cache/bazel/_bazel_bob/9da951b8cb759233037166e28f7ea186/execroot/myproject/bazel-out": "."},
		})
		require.NoError(t, err)
		return response.InitialOutputPathContents
	}
	finalizeBuild := func(buildID string) {
		_, err := d.FinalizeBuild(ctx, &bazeloutputservice.FinalizeBuildRequest{BuildId: buildID, BuildSuccessful: true})
		require.NoError(t, err)
	}
	unchangedSince := func(buildID string) *bazeloutputservice.InitialOutputPathContents {
		return &bazeloutputservice.InitialOutputPathContents{BuildId: buildID}
	}

	// A build creates an output and finalizes it.
	require.Nil(t, startBuild("build1"))
	out := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	out.EXPECT().VirtualApply(gomock.Any()).Return(false).AnyTimes()
	require.NoError(t, factory.path.CreateChildren(map[path.Component]re_vfs.InitialChild{
		path.MustNewComponent("out"): re_vfs.InitialChild{}.FromLeaf(out),
	}, false))
	_, err = d.FinalizeArtifacts(ctx, &bazeloutputservice.FinalizeArtifactsRequest{
		BuildId:   "build1",
		Artifacts: []*bazeloutputservice.FinalizeArtifactsRequest_Artifact{{Path: "out"}},
	})
	require.NoError(t, err)
	finalizeBuild("build1")

	t.Run("RetriedStartBuild", func(t *testing.T) {
		// A retried call to StartBuild() reports the same as
		// the original one.
		testutil.RequireEqualProto(t, unchangedSince("build1"), startBuild("build2"))
		testutil.RequireEqualProto(t, unchangedSince("build1"), startBuild("build2"))
		finalizeBuild("build2")

		// Unless something changed in between. The change is
		// part of the build, and isn't forgotten by retrying.
		testutil.RequireEqualProto(t, unchangedSince("build2"), startBuild("build3"))
		out.EXPECT().Unlink()
		require.NoError(t, factory.path.Remove(path.MustNewComponent("out")))
		require.Nil(t, startBuild("build3"))
		finalizeBuild("build3")
		require.Nil(t, startBuild("build4"), "out was removed during build3")
		finalizeBuild("build4")
	})

	t.Run("ChangeWhileFinalizingOutputPath", func(t *testing.T) {
		// A change made while the output path finalizes a
		// build, for example while uploading files, counts
		// against the next build.
		testutil.RequireEqualProto(t, unchangedSince("build4"), startBuild("build5"))
		late := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
		late.EXPECT().VirtualApply(gomock.Any()).Return(false).AnyTimes()
		factory.onFinalize = func(op cd_vfs.OutputPath) {
			require.NoError(t, op.CreateChildren(map[path.Component]re_vfs.InitialChild{
				path.MustNewComponent("late"): re_vfs.InitialChild{}.FromLeaf(late),
			}, false))
		}
		finalizeBuild("build5")
		factory.onFinalize = nil
		require.Nil(t, startBuild("build6"), "late was created after build5")
	})
}

func TestBazelOutputServiceDirectoryInitialOutputPathContentsHardLink(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	handleAllocator := re_vfs.NewNFSHandleAllocator(random.NewFastSingleThreadedGenerator())
	outputPath := cd_vfs.NewInMemoryOutputPathFactory(mock.NewMockFilePool(ctrl), mock.NewMockSymlinkFactory(ctrl), handleAllocator, sort.Sort, clock.SystemClock).
		StartInitialBuild(path.MustNewComponent("9da951b8cb759233037166e28f7ea186"), nil, digest.MustNewFunction("", remoteexecution.DigestFunction_SHA256), util.DefaultErrorLogger)
	tracker := outputPath.GetChangeTracker()
	require.NotNil(t, tracker)

	// A file of another hierarchy, written to through another
	// pool, that is linked into the output path.
	otherPool := mock.NewMockFilePool(ctrl)
	otherPool.EXPECT().NewFile(gomock.Any(), uint64(0)).Return(mock.NewMockFileReadWriter(ctrl), nil)
	allocator := re_vfs.NewHandleAllocatingFileAllocator(
		re_vfs.NewPoolBackedFileAllocator(otherPool, util.DefaultErrorLogger, func(re_vfs.AttributesMask, *re_vfs.Attributes) {}, re_vfs.NoNamedAttributesFactory),
		handleAllocator)
	leaf, err := allocator.NewFile(pool.ZeroHoleSource, false, 0, re_vfs.ShareMaskWrite)
	require.NoError(t, err)
	var attributes re_vfs.Attributes
	_, s := outputPath.VirtualLink(ctx, path.MustNewComponent("x"), leaf, 0, &attributes)
	require.Equal(t, re_vfs.StatusOK, s)

	_, _, ok := tracker.StartBuild()
	require.False(t, ok, "a hard link to a file of another hierarchy is not reported as foreign")
}

// memoryFilePool is a FilePool backed by byte slices, for driving a
// real output path through BazelOutputServiceDirectory.
type memoryFilePool struct{}

func (memoryFilePool) NewFile(holeSource pool.HoleSource, size uint64) (filesystem.FileReadWriter, error) {
	return &memoryFile{data: make([]byte, size)}, nil
}

type memoryFile struct {
	lock sync.Mutex
	data []byte
}

func (f *memoryFile) ReadAt(b []byte, off int64) (int, error) {
	f.lock.Lock()
	defer f.lock.Unlock()
	if off >= int64(len(f.data)) {
		return 0, io.EOF
	}
	n := copy(b, f.data[off:])
	if n < len(b) {
		return n, io.EOF
	}
	return n, nil
}

func (f *memoryFile) WriteAt(b []byte, off int64) (int, error) {
	f.lock.Lock()
	defer f.lock.Unlock()
	if end := off + int64(len(b)); end > int64(len(f.data)) {
		f.data = append(f.data, make([]byte, end-int64(len(f.data)))...)
	}
	return copy(f.data[off:], b), nil
}

func (f *memoryFile) Truncate(size int64) error {
	f.lock.Lock()
	defer f.lock.Unlock()
	if size < int64(len(f.data)) {
		f.data = f.data[:size]
	} else {
		f.data = append(f.data, make([]byte, size-int64(len(f.data)))...)
	}
	return nil
}

func (f *memoryFile) GetNextRegionOffset(offset int64, regionType filesystem.RegionType) (int64, error) {
	f.lock.Lock()
	defer f.lock.Unlock()
	if offset >= int64(len(f.data)) {
		return 0, io.EOF
	}
	if regionType == filesystem.Data {
		return offset, nil
	}
	return int64(len(f.data)), nil
}

func (f *memoryFile) Len() (int64, error) { return int64(len(f.data)), nil }
func (f *memoryFile) Sync() error         { return nil }
func (f *memoryFile) Close() error        { return nil }

type outputPathTrackingEnv struct {
	t       *testing.T
	ctx     context.Context
	d       *cd_vfs.BazelOutputServiceDirectory
	factory *hookOutputPathFactory
	bin     re_vfs.Directory
}

func newOutputPathTrackingEnv(t *testing.T) *outputPathTrackingEnv {
	ctrl, ctx := gomock.WithContext(context.Background(), t)
	handleAllocator := re_vfs.NewNFSHandleAllocator(random.NewFastSingleThreadedGenerator())
	symlinkFactory := re_vfs.NewHandleAllocatingSymlinkFactory(
		re_vfs.NewBaseSymlinkFactory(func(re_vfs.AttributesMask, *re_vfs.Attributes) {}),
		handleAllocator.New(),
		path.UNIXFormat,
	)
	factory := &hookOutputPathFactory{
		OutputPathFactory: cd_vfs.NewInMemoryOutputPathFactory(memoryFilePool{}, symlinkFactory, handleAllocator, sort.Sort, clock.SystemClock),
	}
	d := cd_vfs.NewBazelOutputServiceDirectory(
		handleAllocator,
		factory,
		mock.NewMockBlobAccess(ctrl),
		mock.NewMockBlobAccess(ctrl),
		mock.NewMockDirectoryFetcher(ctrl),
		symlinkFactory,
		/* maximumTreeSizeBytes = */ 10000,
	)
	return &outputPathTrackingEnv{t: t, ctx: ctx, d: d, factory: factory}
}

func (e *outputPathTrackingEnv) startBuild(buildID string) *bazeloutputservice.InitialOutputPathContents {
	args, err := anypb.New(&bazeloutputservicerev2.StartBuildArgs{
		DigestFunction: remoteexecution.DigestFunction_SHA256,
	})
	require.NoError(e.t, err)
	response, err := e.d.StartBuild(e.ctx, &bazeloutputservice.StartBuildRequest{
		OutputBaseId:      "9da951b8cb759233037166e28f7ea186",
		BuildId:           buildID,
		Args:              args,
		OutputPathPrefix:  "/home/bob/bb_clientd/outputs",
		OutputPathAliases: map[string]string{"/home/bob/.cache/bazel/_bazel_bob/9da951b8cb759233037166e28f7ea186/execroot/myproject/bazel-out": "."},
	})
	require.NoError(e.t, err)
	return response.InitialOutputPathContents
}

func (e *outputPathTrackingEnv) finalizeBuild(buildID string) {
	_, err := e.d.FinalizeBuild(e.ctx, &bazeloutputservice.FinalizeBuildRequest{BuildId: buildID, BuildSuccessful: true})
	require.NoError(e.t, err)
}

func (e *outputPathTrackingEnv) finalizeFile(buildID, p string) {
	locator, err := anypb.New(&bazeloutputservicerev2.FileArtifactLocator{})
	require.NoError(e.t, err)
	_, err = e.d.FinalizeArtifacts(e.ctx, &bazeloutputservice.FinalizeArtifactsRequest{
		BuildId:   buildID,
		Artifacts: []*bazeloutputservice.FinalizeArtifactsRequest_Artifact{{Path: p, Locator: locator}},
	})
	require.NoError(e.t, err)
}

func (e *outputPathTrackingEnv) finalizeTree(buildID, p string) {
	locator, err := anypb.New(&bazeloutputservicerev2.TreeArtifactLocator{})
	require.NoError(e.t, err)
	_, err = e.d.FinalizeArtifacts(e.ctx, &bazeloutputservice.FinalizeArtifactsRequest{
		BuildId:   buildID,
		Artifacts: []*bazeloutputservice.FinalizeArtifactsRequest_Artifact{{Path: p, Locator: locator}},
	})
	require.NoError(e.t, err)
}

func (e *outputPathTrackingEnv) mkdir(parent re_vfs.Directory, name string) re_vfs.Directory {
	var out re_vfs.Attributes
	child, _, s := parent.VirtualMkdir(e.ctx, path.MustNewComponent(name), &re_vfs.Attributes{}, 0, &out)
	require.Equal(e.t, re_vfs.StatusOK, s)
	return child
}

func (e *outputPathTrackingEnv) symlink(parent re_vfs.Directory, name, target string) {
	var attributes, out re_vfs.Attributes
	attributes.SetFileType(filesystem.FileTypeSymlink)
	attributes.SetSymlinkTarget(path.UNIXFormat.NewParser(target))
	_, _, s := parent.VirtualMknod(e.ctx, path.MustNewComponent(name), &attributes, 0, &out)
	require.Equal(e.t, re_vfs.StatusOK, s)
}

func (e *outputPathTrackingEnv) createFile(parent re_vfs.Directory, name string, contents string) re_vfs.Leaf {
	var createAttributes, out re_vfs.Attributes
	createAttributes.SetPermissions(re_vfs.PermissionsRead | re_vfs.PermissionsWrite)
	leaf, _, _, s := parent.VirtualOpenChild(e.ctx, path.MustNewComponent(name), re_vfs.ShareMaskWrite, &createAttributes, nil, 0, &out)
	require.Equal(e.t, re_vfs.StatusOK, s)
	e.write(leaf, contents)
	leaf.VirtualClose(re_vfs.ShareMaskWrite)
	return leaf
}

func (e *outputPathTrackingEnv) write(leaf re_vfs.Leaf, contents string) {
	_, s := leaf.VirtualWrite(e.ctx, []byte(contents), 0)
	require.Equal(e.t, re_vfs.StatusOK, s)
}

func (e *outputPathTrackingEnv) setup() {
	require.Nil(e.t, e.startBuild("build0"))
	e.bin = e.mkdir(e.factory.path, "bin")
	e.finalizeBuild("build0")
}

// Bazel stores the targets of the symbolic links that actions declare
// with ctx.actions.declare_symlink(), but doesn't finalize them. A
// directory that holds only such symbolic links (e.g. a rules_js
// node_modules/ layout) is thus never finalized, but moving it during a
// later build still counts, as the symbolic links are no longer at
// their paths.
func TestBazelOutputServiceDirectoryTrackingMovedUnfinalizedDirectoryWithDeclaredSymlink(t *testing.T) {
	e := newOutputPathTrackingEnv(t)
	e.setup()

	require.NotNil(t, e.startBuild("build1"))
	links := e.mkdir(e.bin, "links")
	e.symlink(links, "dep", "../dep-1.0")
	e.createFile(e.bin, "out", "hello")
	e.finalizeFile("build1", "bin/out")
	e.finalizeBuild("build1")

	// During build2, something other than Bazel moves the
	// directory. bin/links/dep no longer exists.
	require.NotNil(t, e.startBuild("build2"))
	_, _, s := e.bin.VirtualRename(e.ctx, path.MustNewComponent("links"), e.bin, path.MustNewComponent("links.old"))
	require.Equal(t, re_vfs.StatusOK, s)
	e.finalizeBuild("build2")

	require.Nil(t, e.startBuild("build3"), "bin/links/dep, whose target Bazel stored in build1, is gone")
}

// Bazel finalizes a tree's files individually, then the tree as a
// whole. The tree's symbolic links aren't finalized individually, but
// removing one after the tree was finalized still counts.
func TestBazelOutputServiceDirectoryTrackingSymlinkRemovedFromFinalizedTree(t *testing.T) {
	e := newOutputPathTrackingEnv(t)
	e.setup()

	require.NotNil(t, e.startBuild("build1"))
	tree := e.mkdir(e.bin, "tree")
	e.createFile(tree, "a", "hello")
	e.symlink(tree, "link", "a")
	e.finalizeFile("build1", "bin/tree/a")
	e.finalizeTree("build1", "bin/tree")
	_, s := tree.VirtualRemove(e.ctx, path.MustNewComponent("link"), false, true)
	require.Equal(t, re_vfs.StatusOK, s)
	e.finalizeBuild("build1")

	require.Nil(t, e.startBuild("build2"), "bin/tree/link, part of the finalized tree, is gone")
}

// The same holds for a file that is added to a finalized tree
// afterwards, which Bazel's metadata of the tree doesn't list.
func TestBazelOutputServiceDirectoryTrackingFileAddedToFinalizedTree(t *testing.T) {
	e := newOutputPathTrackingEnv(t)
	e.setup()

	require.NotNil(t, e.startBuild("build1"))
	tree := e.mkdir(e.bin, "tree")
	e.createFile(tree, "a", "hello")
	e.finalizeFile("build1", "bin/tree/a")
	e.finalizeTree("build1", "bin/tree")
	e.createFile(tree, "extra", "surprise")
	e.finalizeBuild("build1")

	require.Nil(t, e.startBuild("build2"), "bin/tree/extra isn't part of the tree Bazel finalized")
}

// With nothing changed, the output path is reported as unchanged.
func TestBazelOutputServiceDirectoryTrackingControlUnchanged(t *testing.T) {
	e := newOutputPathTrackingEnv(t)
	e.setup()

	require.NotNil(t, e.startBuild("build1"))
	e.createFile(e.bin, "out", "hello")
	e.finalizeFile("build1", "bin/out")
	e.finalizeBuild("build1")
	require.NotNil(t, e.startBuild("build2"), "control: nothing changed")
}

// Bazel's metadata of an output that is a symbolic link is that of the
// file it resolves to, which may be a file the action created but
// didn't declare. That file is finalized along with the symbolic link,
// so that replacing it during a later build counts.
func TestBazelOutputServiceDirectoryTrackingFinalizedSymlinkToUnfinalizedFile(t *testing.T) {
	e := newOutputPathTrackingEnv(t)
	e.setup()

	require.NotNil(t, e.startBuild("build1"))
	e.createFile(e.bin, "libfoo.so.1", "version 1")
	e.symlink(e.bin, "libfoo.so", "libfoo.so.1")
	e.finalizeFile("build1", "bin/libfoo.so")
	e.finalizeBuild("build1")

	require.NotNil(t, e.startBuild("build2"))
	_, s := e.bin.VirtualRemove(e.ctx, path.MustNewComponent("libfoo.so.1"), false, true)
	require.Equal(t, re_vfs.StatusOK, s)
	e.createFile(e.bin, "libfoo.so.1", "version 2")
	e.finalizeBuild("build2")

	require.Nil(t, e.startBuild("build3"), "bin/libfoo.so now resolves to other contents than Bazel finalized")
}

// FinalizeArtifacts() looks up the path, then reports it to the
// tracker. If a directory along the path that the build created is
// moved in between, nothing is at the path Bazel finalized any more,
// even though the file is still in the directory that was looked up.
// The interleaving is replayed by calling the tracker the way
// FinalizeArtifacts() does.
func TestBazelOutputServiceDirectoryTrackingAncestorMovedBetweenLookupAndFinalized(t *testing.T) {
	ctx := context.Background()
	handleAllocator := re_vfs.NewNFSHandleAllocator(random.NewFastSingleThreadedGenerator())
	symlinkFactory := re_vfs.NewHandleAllocatingSymlinkFactory(
		re_vfs.NewBaseSymlinkFactory(func(re_vfs.AttributesMask, *re_vfs.Attributes) {}),
		handleAllocator.New(),
		path.UNIXFormat,
	)
	outputPath := cd_vfs.NewInMemoryOutputPathFactory(memoryFilePool{}, symlinkFactory, handleAllocator, sort.Sort, clock.SystemClock).
		StartInitialBuild(path.MustNewComponent("9da951b8cb759233037166e28f7ea186"), nil, digest.MustNewFunction("", remoteexecution.DigestFunction_SHA256), util.DefaultErrorLogger)
	tracker := outputPath.GetChangeTracker()
	e := &outputPathTrackingEnv{t: t, ctx: ctx}

	generation, _, _ := tracker.StartBuild()
	binDirectory := e.mkdir(outputPath, "bin")
	x := e.mkdir(binDirectory, "x")
	e.createFile(x, "name", "hello")

	// FinalizeArtifacts("bin/x/name") looks the path up.
	bin, ok := mustLookupDirectory(t, outputPath, "bin")
	require.True(t, ok)
	xLooked, ok := mustLookupDirectory(t, bin, "x")
	require.True(t, ok)
	child, err := xLooked.LookupChild(path.MustNewComponent("name"))
	require.NoError(t, err)
	_, leaf := child.GetPair()

	// Meanwhile, bin/x is moved away and recreated empty.
	_, _, s := binDirectory.VirtualRename(ctx, path.MustNewComponent("x"), binDirectory, path.MustNewComponent("x.old"))
	require.Equal(t, re_vfs.StatusOK, s)
	e.mkdir(binDirectory, "x")

	// FinalizeArtifacts() then reports what it looked up.
	directories := []re_vfs.PrepopulatedDirectory{outputPath, bin, xLooked}
	tracker.Finalized(generation, directories, components("bin", "x", "name"), leaf)
	tracker.CheckStillAtPath(generation, directories, components("bin", "x", "name"), re_vfs.PrepopulatedDirectoryChild{}.FromLeaf(leaf))
	accounted, _ := tracker.FinishBuild(generation, true)
	require.False(t, accounted, "bin/x/name, which Bazel finalized, doesn't exist")
}

func mustLookupDirectory(t *testing.T, parent re_vfs.PrepopulatedDirectory, name string) (re_vfs.PrepopulatedDirectory, bool) {
	child, err := parent.LookupChild(path.MustNewComponent(name))
	require.NoError(t, err)
	directory, _ := child.GetPair()
	return directory, directory != nil
}

// Bazel creates symbolic links with absolute targets in its execution
// root, which the output path aliases resolve. Targets outside the
// output path aren't tracked.
func TestBazelOutputServiceDirectoryTrackingAbsoluteSymlinkTargets(t *testing.T) {
	e := newOutputPathTrackingEnv(t)
	e.setup()

	require.NotNil(t, e.startBuild("build1"))
	e.createFile(e.bin, "libfoo.so.1", "version 1")
	e.symlink(e.bin, "libfoo.so", "/home/bob/.cache/bazel/_bazel_bob/9da951b8cb759233037166e28f7ea186/execroot/myproject/bazel-out/bin/libfoo.so.1")
	e.symlink(e.bin, "system", "/usr/lib/libc.so")
	e.finalizeFile("build1", "bin/libfoo.so")
	e.finalizeFile("build1", "bin/system")
	e.finalizeBuild("build1")

	require.NotNil(t, e.startBuild("build2"))
	e.finalizeBuild("build2")
	require.NotNil(t, e.startBuild("build3"), "nothing changed")

	_, s := e.bin.VirtualRemove(e.ctx, path.MustNewComponent("libfoo.so.1"), false, true)
	require.Equal(t, re_vfs.StatusOK, s)
	e.createFile(e.bin, "libfoo.so.1", "version 2")
	e.finalizeBuild("build3")

	require.Nil(t, e.startBuild("build4"), "bin/libfoo.so now resolves to other contents than Bazel finalized")
}
