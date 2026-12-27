package virtual_test

import (
	"context"
	"sort"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-clientd/internal/mock"
	cd_vfs "github.com/buildbarn/bb-clientd/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	re_vfs "github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

func TestInMemoryOutputPathFactory(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	filePool := mock.NewMockFilePool(ctrl)
	namedAttributesFilePool := mock.NewMockFilePool(ctrl)
	symlinkFactory := mock.NewMockSymlinkFactory(ctrl)
	handleAllocator := mock.NewMockStatefulHandleAllocator(ctrl)
	clock := mock.NewMockClock(ctrl)
	outputPathFactory := cd_vfs.NewInMemoryOutputPathFactory(filePool, namedAttributesFilePool, symlinkFactory, handleAllocator, sort.Sort, clock)

	// StartInitialBuild() should create a new in-memory directory.
	handleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
	handleAllocator.EXPECT().New().Return(handleAllocation)
	directoryHandle := mock.NewMockStatefulDirectoryHandle(ctrl)
	handleAllocation.EXPECT().AsStatefulDirectory(gomock.Any()).Return(directoryHandle)
	clock.EXPECT().Now().Return(time.Unix(1000, 0))

	casFileFactory := mock.NewMockCASFileFactory(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	outputPath := outputPathFactory.StartInitialBuild(
		path.MustNewComponent("my-output-path"),
		casFileFactory,
		digest.MustNewFunction("default-scheduler", remoteexecution.DigestFunction_SHA256),
		errorLogger,
	)

	// The last data modification time on the root directory
	// should be the same as provided above.
	directoryHandle.EXPECT().GetAttributes(re_vfs.AttributesMaskLastDataModificationTime, gomock.Any())

	var attributes re_vfs.Attributes
	outputPath.VirtualGetAttributes(ctx, re_vfs.AttributesMaskLastDataModificationTime, &attributes)
	lastDataModificationTime, ok := attributes.GetLastDataModificationTime()
	require.True(t, ok)
	require.Equal(t, time.Unix(1000, 0), lastDataModificationTime)

	// Named attributes should be stored in their own file pool, as
	// they tend to be a lot smaller than regular files.
	namedAttributesHandleAllocation := mock.NewMockStatefulHandleAllocation(ctrl)
	handleAllocator.EXPECT().New().Return(namedAttributesHandleAllocation)
	namedAttributesDirectoryHandle := mock.NewMockStatefulDirectoryHandle(ctrl)
	namedAttributesHandleAllocation.EXPECT().AsStatefulDirectory(gomock.Any()).Return(namedAttributesDirectoryHandle)
	clock.EXPECT().Now().Return(time.Unix(1001, 0)).AnyTimes()
	namedAttributesDirectoryHandle.EXPECT().GetAttributes(re_vfs.AttributesMask(0), gomock.Any())
	namedAttributes, s := outputPath.VirtualOpenNamedAttributes(ctx, true, 0, &re_vfs.Attributes{})
	require.Equal(t, re_vfs.StatusOK, s)

	namedAttributesFilePool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).
		Return(nil, status.Error(codes.Unavailable, "Out of storage"))
	errorLogger.EXPECT().Log(testutil.EqStatus(t, status.Error(codes.Unavailable, "Failed to create new file: Out of storage")))
	_, _, _, s = namedAttributes.VirtualOpenChild(
		ctx,
		path.MustNewComponent("com.apple.provenance"),
		re_vfs.ShareMaskWrite,
		&re_vfs.Attributes{},
		nil,
		0,
		&re_vfs.Attributes{},
	)
	require.Equal(t, re_vfs.StatusErrIO, s)
}
