package virtual_test

import (
	"context"
	"syscall"
	"testing"

	"github.com/buildbarn/bb-clientd/internal/mock"
	cd_vfs "github.com/buildbarn/bb-clientd/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	re_vfs "github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
)

// newLeaf creates a leaf whose attributes are set by the function that
// is provided.
func newLeaf(ctrl *gomock.Controller, setAttributes func(attributes *re_vfs.Attributes)) *mock.MockLinkableLeaf {
	leaf := mock.NewMockLinkableLeaf(ctrl)
	leaf.EXPECT().VirtualGetAttributes(gomock.Any(), gomock.Any(), gomock.Any()).
		Do(func(ctx context.Context, requested re_vfs.AttributesMask, attributes *re_vfs.Attributes) {
			attributes.SetChangeID(0)
			setAttributes(attributes)
		}).
		AnyTimes()
	return leaf
}

func newLeafOfType(ctrl *gomock.Controller, fileType filesystem.FileType) *mock.MockLinkableLeaf {
	return newLeaf(ctrl, func(attributes *re_vfs.Attributes) {
		attributes.SetFileType(fileType)
	})
}

func newSymlink(ctrl *gomock.Controller, target string) *mock.MockLinkableLeaf {
	return newLeaf(ctrl, func(attributes *re_vfs.Attributes) {
		attributes.SetFileType(filesystem.FileTypeSymlink)
		attributes.SetSymlinkTarget(path.UNIXFormat.NewParser(target))
	})
}

func fromLeaf(leaf re_vfs.LinkableLeaf) re_vfs.PrepopulatedDirectoryChild {
	return re_vfs.PrepopulatedDirectoryChild{}.FromLeaf(leaf)
}

func fromDirectory(directory re_vfs.PrepopulatedDirectory) re_vfs.PrepopulatedDirectoryChild {
	return re_vfs.PrepopulatedDirectoryChild{}.FromDirectory(directory)
}

func components(names ...string) []path.Component {
	var l []path.Component
	for _, name := range names {
		l = append(l, path.MustNewComponent(name))
	}
	return l
}

// expectPresent lets FinishBuild() find a leaf that Bazel finalized.
func expectPresent(directory *mock.MockPrepopulatedDirectory, name string, leaf re_vfs.LinkableLeaf) {
	directory.EXPECT().LookupChild(path.MustNewComponent(name)).Return(fromLeaf(leaf), nil).AnyTimes()
}

func startBuild(tracker *cd_vfs.OutputPathChangeTracker) uint64 {
	generation, _, _ := tracker.StartBuild()
	return generation
}

// finishBuild returns whether the changes made during a build are
// accounted for.
func finishBuild(tracker *cd_vfs.OutputPathChangeTracker, generation uint64, successful bool) bool {
	accounted, _ := tracker.FinishBuild(generation, successful)
	return accounted
}

func TestOutputPathChangeTrackerBetweenBuilds(t *testing.T) {
	ctrl := gomock.NewController(t)
	tracker := cd_vfs.NewOutputPathChangeTracker()
	root := mock.NewMockPrepopulatedDirectory(ctrl)

	generation, count, ok := tracker.StartBuild()
	require.True(t, ok)
	accounted, afterBuild := tracker.FinishBuild(generation, true)
	require.True(t, accounted)
	require.Equal(t, count, afterBuild)

	// Any change between builds is counted, including ones to
	// files that don't matter to Bazel.
	tracker.EntryRemoved(root, path.MustNewComponent("stdout"), fromLeaf(newLeafOfType(ctrl, filesystem.FileTypeRegularFile)), false)
	_, count, ok = tracker.StartBuild()
	require.True(t, ok)
	require.Greater(t, count, afterBuild)
}

func TestOutputPathChangeTrackerFinalizedAgain(t *testing.T) {
	ctrl := gomock.NewController(t)
	tracker := cd_vfs.NewOutputPathChangeTracker()
	root := mock.NewMockPrepopulatedDirectory(ctrl)
	bin := mock.NewMockPrepopulatedDirectory(ctrl)

	// Bazel removes an output before rerunning its action, and
	// finalizes the new one afterwards.
	generation := startBuild(tracker)
	tracker.EntryRemoved(bin, path.MustNewComponent("out"), fromLeaf(newLeafOfType(ctrl, filesystem.FileTypeRegularFile)), false)
	out := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	tracker.EntryAdded(bin, path.MustNewComponent("out"), fromLeaf(out), re_vfs.EntryCreated)
	tracker.Finalized(generation, []re_vfs.PrepopulatedDirectory{root, bin}, components("bin", "out"), out)
	expectPresent(bin, "out", out)
	require.True(t, finishBuild(tracker, generation, true))

	// If it isn't finalized again, for example because the action
	// failed or because someone else removed it, the build's
	// results can't be vouched for.
	generation = startBuild(tracker)
	tracker.EntryRemoved(bin, path.MustNewComponent("out"), fromLeaf(out), false)
	require.False(t, finishBuild(tracker, generation, true))

	// The same holds when a file is moved away.
	generation = startBuild(tracker)
	tracker.EntryRemoved(bin, path.MustNewComponent("out"), fromLeaf(out), true)
	require.False(t, finishBuild(tracker, generation, true))

	// Removing files created during the build doesn't matter.
	generation = startBuild(tracker)
	temporary := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	tracker.EntryAdded(bin, path.MustNewComponent("stdout"), fromLeaf(temporary), re_vfs.EntryCreated)
	tracker.EntryRemoved(bin, path.MustNewComponent("stdout"), fromLeaf(temporary), false)
	require.True(t, finishBuild(tracker, generation, true))
}

func TestOutputPathChangeTrackerSymlinks(t *testing.T) {
	ctrl := gomock.NewController(t)
	tracker := cd_vfs.NewOutputPathChangeTracker()
	root := mock.NewMockPrepopulatedDirectory(ctrl)
	bin := mock.NewMockPrepopulatedDirectory(ctrl)

	// Bazel doesn't finalize symbolic links whose targets it
	// doesn't resolve, but it stores their targets. Creating one
	// again with the same target accounts for it.
	generation := startBuild(tracker)
	tracker.EntryRemoved(bin, path.MustNewComponent("link"), fromLeaf(newSymlink(ctrl, "../target")), false)
	tracker.EntryAdded(bin, path.MustNewComponent("link"), fromLeaf(newSymlink(ctrl, "../target")), re_vfs.EntryCreated)
	require.True(t, finishBuild(tracker, generation, true))

	// Creating one with another target doesn't.
	generation = startBuild(tracker)
	tracker.EntryRemoved(bin, path.MustNewComponent("link"), fromLeaf(newSymlink(ctrl, "../target")), false)
	tracker.EntryAdded(bin, path.MustNewComponent("link"), fromLeaf(newSymlink(ctrl, "../other")), re_vfs.EntryCreated)
	require.False(t, finishBuild(tracker, generation, true), "bin/link points elsewhere")

	// Neither does removing it again.
	generation = startBuild(tracker)
	tracker.EntryRemoved(bin, path.MustNewComponent("link"), fromLeaf(newSymlink(ctrl, "../target")), false)
	recreated := newSymlink(ctrl, "../target")
	tracker.EntryAdded(bin, path.MustNewComponent("link"), fromLeaf(recreated), re_vfs.EntryCreated)
	tracker.EntryRemoved(bin, path.MustNewComponent("link"), fromLeaf(recreated), false)
	require.False(t, finishBuild(tracker, generation, true), "bin/link is gone")

	// A symbolic link that Bazel resolves is finalized like a file.
	generation = startBuild(tracker)
	tracker.EntryRemoved(bin, path.MustNewComponent("link"), fromLeaf(newSymlink(ctrl, "../target")), false)
	resolved := newSymlink(ctrl, "../other")
	tracker.EntryAdded(bin, path.MustNewComponent("link"), fromLeaf(resolved), re_vfs.EntryCreated)
	tracker.Finalized(generation, []re_vfs.PrepopulatedDirectory{root, bin}, components("bin", "link"), resolved)
	expectPresent(bin, "link", resolved)
	require.True(t, finishBuild(tracker, generation, true))

	// Symbolic links that a build creates aren't forgiven later,
	// as Bazel may have stored their targets without finalizing
	// them.
	generation = startBuild(tracker)
	tracker.EntryAdded(bin, path.MustNewComponent("new"), fromLeaf(newSymlink(ctrl, "x")), re_vfs.EntryCreated)
	require.True(t, finishBuild(tracker, generation, true))
	generation = startBuild(tracker)
	tracker.EntryRemoved(bin, path.MustNewComponent("new"), fromLeaf(newSymlink(ctrl, "x")), false)
	require.False(t, finishBuild(tracker, generation, true), "bin/new is gone")
}

func TestOutputPathChangeTrackerUnfinalizedFiles(t *testing.T) {
	ctrl := gomock.NewController(t)
	tracker := cd_vfs.NewOutputPathChangeTracker()
	root := mock.NewMockPrepopulatedDirectory(ctrl)
	actions := mock.NewMockPrepopulatedDirectory(ctrl)

	// A build creates an output that Bazel finalizes, and a file
	// holding an action's output in a directory of its own, which
	// it doesn't.
	generation := startBuild(tracker)
	out := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	tracker.EntryAdded(root, path.MustNewComponent("out"), fromLeaf(out), re_vfs.EntryCreated)
	tracker.Finalized(generation, []re_vfs.PrepopulatedDirectory{root}, components("out"), out)
	expectPresent(root, "out", out)
	tracker.EntryAdded(root, path.MustNewComponent("actions"), fromDirectory(actions), re_vfs.EntryCreated)
	stdout := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	tracker.EntryAdded(actions, path.MustNewComponent("stdout-1"), fromLeaf(stdout), re_vfs.EntryCreated)
	require.True(t, finishBuild(tracker, generation, true))

	// The next build may remove the latter without finalizing it
	// again, as Bazel has no metadata of it in its action cache.
	generation = startBuild(tracker)
	tracker.EntryRemoved(actions, path.MustNewComponent("stdout-1"), fromLeaf(stdout), false)
	tracker.EntryRemoved(root, path.MustNewComponent("actions"), fromDirectory(actions), false)
	require.True(t, finishBuild(tracker, generation, true))

	// But not the former.
	generation = startBuild(tracker)
	tracker.EntryRemoved(root, path.MustNewComponent("out"), fromLeaf(out), false)
	require.False(t, finishBuild(tracker, generation, true))
}

func TestOutputPathChangeTrackerUnfinalizedDirectories(t *testing.T) {
	ctrl := gomock.NewController(t)
	tracker := cd_vfs.NewOutputPathChangeTracker()
	root := mock.NewMockPrepopulatedDirectory(ctrl)
	bin := mock.NewMockPrepopulatedDirectory(ctrl)
	empty := mock.NewMockPrepopulatedDirectory(ctrl)

	// A directory that holds an output Bazel finalized, and an
	// empty one.
	generation := startBuild(tracker)
	tracker.EntryAdded(root, path.MustNewComponent("bin"), fromDirectory(bin), re_vfs.EntryCreated)
	out := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	tracker.EntryAdded(bin, path.MustNewComponent("out"), fromLeaf(out), re_vfs.EntryCreated)
	tracker.Finalized(generation, []re_vfs.PrepopulatedDirectory{root, bin}, components("bin", "out"), out)
	expectPresent(bin, "out", out)
	tracker.EntryAdded(root, path.MustNewComponent("empty"), fromDirectory(empty), re_vfs.EntryCreated)
	require.True(t, finishBuild(tracker, generation, true))

	// The empty directory may be removed later on.
	generation = startBuild(tracker)
	tracker.EntryRemoved(root, path.MustNewComponent("empty"), fromDirectory(empty), false)
	require.True(t, finishBuild(tracker, generation, true))

	// The other one may not.
	generation = startBuild(tracker)
	tracker.EntryRemoved(bin, path.MustNewComponent("out"), fromLeaf(out), false)
	tracker.EntryRemoved(root, path.MustNewComponent("bin"), fromDirectory(bin), false)
	require.False(t, finishBuild(tracker, generation, true))
}

func TestOutputPathChangeTrackerRootDirectory(t *testing.T) {
	ctrl := gomock.NewController(t)
	tracker := cd_vfs.NewOutputPathChangeTracker()
	root := mock.NewMockPrepopulatedDirectory(ctrl)
	tracker.SetRootDirectory(root)

	// Files in the root directory are reported against the root
	// directory itself, but finalized through the output path
	// that wraps it.
	generation := startBuild(tracker)
	tracker.EntryRemoved(root, path.MustNewComponent("volatile-status.txt"), fromLeaf(newLeafOfType(ctrl, filesystem.FileTypeRegularFile)), false)
	status := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	tracker.EntryAdded(root, path.MustNewComponent("volatile-status.txt"), fromLeaf(status), re_vfs.EntryCreated)
	tracker.Finalized(generation, []re_vfs.PrepopulatedDirectory{mock.NewMockPrepopulatedDirectory(ctrl)}, components("volatile-status.txt"), status)
	expectPresent(root, "volatile-status.txt", status)
	require.True(t, finishBuild(tracker, generation, true))
}

func TestOutputPathChangeTrackerRemovedDirectory(t *testing.T) {
	ctrl := gomock.NewController(t)
	tracker := cd_vfs.NewOutputPathChangeTracker()
	root := mock.NewMockPrepopulatedDirectory(ctrl)
	oldTree := mock.NewMockPrepopulatedDirectory(ctrl)
	newTree := mock.NewMockPrepopulatedDirectory(ctrl)

	// Bazel removes a directory of outputs file by file, then the
	// directory itself. It creates the directory again and
	// finalizes the files it puts in it.
	generation := startBuild(tracker)
	tracker.EntryRemoved(oldTree, path.MustNewComponent("a"), fromLeaf(newLeafOfType(ctrl, filesystem.FileTypeRegularFile)), false)
	tracker.EntryRemoved(root, path.MustNewComponent("tree"), fromDirectory(oldTree), false)
	tracker.EntryAdded(root, path.MustNewComponent("tree"), fromDirectory(newTree), re_vfs.EntryCreated)
	a := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	tracker.EntryAdded(newTree, path.MustNewComponent("a"), fromLeaf(a), re_vfs.EntryCreated)
	tracker.Finalized(generation, []re_vfs.PrepopulatedDirectory{root, newTree}, components("tree", "a"), a)
	expectPresent(newTree, "a", a)
	require.True(t, finishBuild(tracker, generation, true))

	// A directory removed before its contents is handled the same.
	generation = startBuild(tracker)
	tracker.EntryRemoved(root, path.MustNewComponent("tree"), fromDirectory(newTree), false)
	tracker.EntryRemoved(newTree, path.MustNewComponent("a"), fromLeaf(a), false)
	tracker.EntryRemoved(newTree, path.MustNewComponent("b"), fromLeaf(newLeafOfType(ctrl, filesystem.FileTypeRegularFile)), false)
	tracker.EntryAdded(root, path.MustNewComponent("tree"), fromDirectory(oldTree), re_vfs.EntryCreated)
	a = newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	tracker.EntryAdded(oldTree, path.MustNewComponent("a"), fromLeaf(a), re_vfs.EntryCreated)
	tracker.Finalized(generation, []re_vfs.PrepopulatedDirectory{root, oldTree}, components("tree", "a"), a)
	expectPresent(oldTree, "a", a)
	require.False(t, finishBuild(tracker, generation, true), "tree/b was not finalized again")

	// A directory that isn't created again, such as an empty tree
	// artifact, can't be vouched for.
	generation = startBuild(tracker)
	tracker.EntryRemoved(root, path.MustNewComponent("empty"), fromDirectory(mock.NewMockPrepopulatedDirectory(ctrl)), false)
	require.False(t, finishBuild(tracker, generation, true), "empty was not created again")

	// Neither can one that is created again and removed.
	generation = startBuild(tracker)
	tracker.EntryRemoved(root, path.MustNewComponent("empty"), fromDirectory(mock.NewMockPrepopulatedDirectory(ctrl)), false)
	recreated := mock.NewMockPrepopulatedDirectory(ctrl)
	tracker.EntryAdded(root, path.MustNewComponent("empty"), fromDirectory(recreated), re_vfs.EntryCreated)
	tracker.EntryRemoved(root, path.MustNewComponent("empty"), fromDirectory(recreated), false)
	require.False(t, finishBuild(tracker, generation, true), "empty is gone")

	// Moving a directory that existed when the build started
	// moves files that Bazel may still expect at their old paths.
	generation = startBuild(tracker)
	tracker.EntryRemoved(root, path.MustNewComponent("tree"), fromDirectory(oldTree), true)
	require.False(t, finishBuild(tracker, generation, true))

	// So does discarding contents that were never loaded.
	generation = startBuild(tracker)
	tracker.InitialContentsDiscarded(oldTree)
	require.False(t, finishBuild(tracker, generation, true))

	// Unless the directory was created during the build.
	generation = startBuild(tracker)
	tracker.EntryAdded(root, path.MustNewComponent("new"), fromDirectory(newTree), re_vfs.EntryCreated)
	tracker.InitialContentsDiscarded(newTree)
	tracker.EntryRemoved(root, path.MustNewComponent("new"), fromDirectory(newTree), true)
	require.True(t, finishBuild(tracker, generation, true))
}

func TestOutputPathChangeTrackerFinalizedPathNotFound(t *testing.T) {
	tracker := cd_vfs.NewOutputPathChangeTracker()
	generation := startBuild(tracker)
	tracker.FinalizedPathNotFound(generation)
	require.False(t, finishBuild(tracker, generation, true))
}

func TestOutputPathChangeTrackerChangedAfterFinalizing(t *testing.T) {
	ctrl := gomock.NewController(t)
	tracker := cd_vfs.NewOutputPathChangeTracker()
	root := mock.NewMockPrepopulatedDirectory(ctrl)
	bin := mock.NewMockPrepopulatedDirectory(ctrl)
	finalize := func(generation uint64, leaf re_vfs.LinkableLeaf) {
		tracker.EntryAdded(bin, path.MustNewComponent("out"), fromLeaf(leaf), re_vfs.EntryCreated)
		tracker.Finalized(generation, []re_vfs.PrepopulatedDirectory{root, bin}, components("bin", "out"), leaf)
	}

	// A file removed after Bazel finalized it.
	generation := startBuild(tracker)
	out := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	finalize(generation, out)
	tracker.EntryRemoved(bin, path.MustNewComponent("out"), fromLeaf(out), false)
	bin.EXPECT().LookupChild(path.MustNewComponent("out")).Return(re_vfs.PrepopulatedDirectoryChild{}, syscall.ENOENT)
	require.False(t, finishBuild(tracker, generation, true), "bin/out was removed")

	// A file replaced after Bazel finalized it, or while Bazel
	// finalized it.
	generation = startBuild(tracker)
	finalize(generation, out)
	replacement := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	tracker.EntryRemoved(bin, path.MustNewComponent("out"), fromLeaf(out), false)
	tracker.EntryAdded(bin, path.MustNewComponent("out"), fromLeaf(replacement), re_vfs.EntryCreated)
	bin.EXPECT().LookupChild(path.MustNewComponent("out")).Return(fromLeaf(replacement), nil)
	require.False(t, finishBuild(tracker, generation, true), "bin/out was replaced")

	// A file written to after Bazel finalized it.
	generation = startBuild(tracker)
	changeID := uint64(1)
	written := newLeaf(ctrl, func(attributes *re_vfs.Attributes) {
		attributes.SetFileType(filesystem.FileTypeRegularFile)
		attributes.SetChangeID(changeID)
	})
	finalize(generation, written)
	changeID++
	expectPresent(bin, "out", written)
	require.False(t, finishBuild(tracker, generation, true), "bin/out was written to")

	// A directory that holds a file Bazel finalized is moved.
	generation = startBuild(tracker)
	finalize(generation, written)
	tracker.EntryRemoved(root, path.MustNewComponent("bin"), fromDirectory(bin), true)
	require.False(t, finishBuild(tracker, generation, true), "bin was moved")
}

func TestOutputPathChangeTrackerLateFinalize(t *testing.T) {
	ctrl := gomock.NewController(t)
	tracker := cd_vfs.NewOutputPathChangeTracker()
	root := mock.NewMockPrepopulatedDirectory(ctrl)

	// A file that the first build created without finalizing it.
	generation1 := startBuild(tracker)
	out := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	tracker.EntryAdded(root, path.MustNewComponent("out"), fromLeaf(out), re_vfs.EntryCreated)
	require.True(t, finishBuild(tracker, generation1, true))

	// A call to finalize a file during the first build that arrives
	// during the next one doesn't account for that file's removal
	// during the next one...
	generation2 := startBuild(tracker)
	tracker.EntryRemoved(root, path.MustNewComponent("other"), fromLeaf(newLeafOfType(ctrl, filesystem.FileTypeRegularFile)), false)
	tracker.Finalized(generation1, []re_vfs.PrepopulatedDirectory{root}, components("other"), newLeafOfType(ctrl, filesystem.FileTypeRegularFile))
	require.False(t, finishBuild(tracker, generation2, true), "other was not finalized during this build")

	// ...but Bazel may now have metadata of the file, so its
	// removal can't be forgiven anymore.
	tracker.Finalized(generation1, []re_vfs.PrepopulatedDirectory{root}, components("out"), out)
	generation3 := startBuild(tracker)
	tracker.EntryRemoved(root, path.MustNewComponent("out"), fromLeaf(out), false)
	require.False(t, finishBuild(tracker, generation3, true), "out was removed")

	// The first build can't be finished anymore either.
	require.False(t, finishBuild(tracker, generation1, true))
}

func TestOutputPathChangeTrackerForeignFiles(t *testing.T) {
	ctrl := gomock.NewController(t)
	tracker := cd_vfs.NewOutputPathChangeTracker()
	root := mock.NewMockPrepopulatedDirectory(ctrl)

	// Writes to a file moved here from another hierarchy go
	// unnoticed, so its presence prevents reporting anything.
	foreign := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	tracker.EntryAdded(root, path.MustNewComponent("x"), fromLeaf(foreign), re_vfs.EntryMovedFromOtherHierarchy)
	generation, _, ok := tracker.StartBuild()
	require.False(t, ok)
	require.False(t, finishBuild(tracker, generation, true))
	_, ok = tracker.GetChangeCount()
	require.False(t, ok)

	// Until it is gone again.
	tracker.EntryRemoved(root, path.MustNewComponent("x"), fromLeaf(foreign), false)
	generation, _, ok = tracker.StartBuild()
	require.True(t, ok)
	require.True(t, finishBuild(tracker, generation, true))

	// The same holds for files linked here, as they may belong to
	// another hierarchy.
	tracker.EntryAdded(root, path.MustNewComponent("y"), fromLeaf(foreign), re_vfs.EntryLinked)
	_, ok = tracker.GetChangeCount()
	require.False(t, ok)
	tracker.EntryRemoved(root, path.MustNewComponent("y"), fromLeaf(foreign), false)
	_, ok = tracker.GetChangeCount()
	require.True(t, ok)
}

func TestOutputPathChangeTrackerFilePool(t *testing.T) {
	ctrl := gomock.NewController(t)
	tracker := cd_vfs.NewOutputPathChangeTracker()
	basePool := mock.NewMockFilePool(ctrl)
	p := tracker.NewFilePool(basePool)

	before := mock.NewMockFileReadWriter(ctrl)
	basePool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(before, nil)
	fBefore, err := p.NewFile(pool.ZeroHoleSource, 0)
	require.NoError(t, err)

	// Writes between builds are counted.
	count, _ := tracker.GetChangeCount()
	before.EXPECT().WriteAt([]byte("x"), int64(0)).Return(1, nil)
	_, err = fBefore.WriteAt([]byte("x"), 0)
	require.NoError(t, err)
	countAfterWrite, _ := tracker.GetChangeCount()
	require.Equal(t, count+1, countAfterWrite)

	// Writing to files created during a build is what builds do.
	generation := startBuild(tracker)
	during := mock.NewMockFileReadWriter(ctrl)
	basePool.EXPECT().NewFile(pool.ZeroHoleSource, uint64(0)).Return(during, nil)
	fDuring, err := p.NewFile(pool.ZeroHoleSource, 0)
	require.NoError(t, err)
	during.EXPECT().WriteAt([]byte("y"), int64(0)).Return(1, nil)
	_, err = fDuring.WriteAt([]byte("y"), 0)
	require.NoError(t, err)
	during.EXPECT().Truncate(int64(0)).Return(nil)
	require.NoError(t, fDuring.Truncate(0))
	accounted, countAfterBuild := tracker.FinishBuild(generation, true)
	require.True(t, accounted)

	// Once the build is over, they count as well.
	during.EXPECT().WriteAt([]byte("z"), int64(0)).Return(1, nil)
	_, err = fDuring.WriteAt([]byte("z"), 0)
	require.NoError(t, err)
	_, count, _ = tracker.StartBuild()
	require.Equal(t, countAfterBuild+1, count)

	// Writing to files that existed when the build started changes
	// what was there.
	generation = startBuild(tracker)
	before.EXPECT().Truncate(int64(0)).Return(nil)
	require.NoError(t, fBefore.Truncate(0))
	require.False(t, finishBuild(tracker, generation, true))
}

func TestOutputPathChangeTrackerHardLinks(t *testing.T) {
	ctrl := gomock.NewController(t)
	tracker := cd_vfs.NewOutputPathChangeTracker()
	bin := mock.NewMockPrepopulatedDirectory(ctrl)

	// Linking a file that was present when the build started and
	// removing the original removes the original, even though the
	// file itself was just added under another name.
	out := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	generation := startBuild(tracker)
	tracker.EntryAdded(bin, path.MustNewComponent("copy"), fromLeaf(out), re_vfs.EntryLinked)
	tracker.EntryRemoved(bin, path.MustNewComponent("copy"), fromLeaf(out), false)
	tracker.EntryRemoved(bin, path.MustNewComponent("out"), fromLeaf(out), false)
	require.False(t, finishBuild(tracker, generation, true))
}

func TestOutputPathChangeTrackerUnsuccessfulBuild(t *testing.T) {
	ctrl := gomock.NewController(t)
	tracker := cd_vfs.NewOutputPathChangeTracker()
	actions := mock.NewMockPrepopulatedDirectory(ctrl)

	// Bazel may not have finalized the outputs of a build that
	// failed or was interrupted, so the files it created count as
	// present when the next build starts.
	generation := startBuild(tracker)
	out := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	tracker.EntryAdded(actions, path.MustNewComponent("out"), fromLeaf(out), re_vfs.EntryCreated)
	require.True(t, finishBuild(tracker, generation, false))

	generation = startBuild(tracker)
	tracker.EntryRemoved(actions, path.MustNewComponent("out"), fromLeaf(out), false)
	require.False(t, finishBuild(tracker, generation, true))
}

func TestOutputPathChangeTrackerUnaccountedBuild(t *testing.T) {
	ctrl := gomock.NewController(t)
	tracker := cd_vfs.NewOutputPathChangeTracker()
	root := mock.NewMockPrepopulatedDirectory(ctrl)
	tracker.SetRootDirectory(root)

	generation := startBuild(tracker)
	f0 := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	tracker.EntryAdded(root, path.MustNewComponent("out"), fromLeaf(f0), re_vfs.EntryCreated)
	tracker.Finalized(generation, []re_vfs.PrepopulatedDirectory{root}, components("out"), f0)
	root.EXPECT().LookupChild(path.MustNewComponent("out")).Return(fromLeaf(f0), nil)
	require.True(t, finishBuild(tracker, generation, true))

	// A file Bazel has metadata of is replaced behind its back,
	// while another action writes a file that Bazel doesn't
	// finalize, such as its standard output.
	generation = startBuild(tracker)
	tracker.EntryRemoved(root, path.MustNewComponent("out"), fromLeaf(f0), false)
	f1 := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	tracker.EntryAdded(root, path.MustNewComponent("out"), fromLeaf(f1), re_vfs.EntryCreated)
	stdout := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	tracker.EntryAdded(root, path.MustNewComponent("stdout"), fromLeaf(stdout), re_vfs.EntryCreated)
	require.False(t, finishBuild(tracker, generation, true))

	// The replacement may have the same contents, in which case
	// Bazel checks it during the next build and finalizes it.
	// Removing the file that Bazel never relied on doesn't matter,
	// even though the build that created it was not accounted for.
	generation = startBuild(tracker)
	tracker.Finalized(generation, []re_vfs.PrepopulatedDirectory{root}, components("out"), f1)
	tracker.EntryRemoved(root, path.MustNewComponent("stdout"), fromLeaf(stdout), false)
	expectPresent(root, "out", f1)
	require.True(t, finishBuild(tracker, generation, true), "stdout was never finalized")

	// As Bazel relies on the replacement, its removal can't be
	// forgiven.
	generation = startBuild(tracker)
	tracker.EntryRemoved(root, path.MustNewComponent("out"), fromLeaf(f1), false)
	require.False(t, finishBuild(tracker, generation, true), "out was finalized")

	// After a build that is accounted for, removing a file that it
	// created and Bazel didn't finalize is forgiven as well.
	generation = startBuild(tracker)
	stdout = newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	tracker.EntryAdded(root, path.MustNewComponent("stdout"), fromLeaf(stdout), re_vfs.EntryCreated)
	require.True(t, finishBuild(tracker, generation, true))
	generation = startBuild(tracker)
	tracker.EntryRemoved(root, path.MustNewComponent("stdout"), fromLeaf(stdout), false)
	require.True(t, finishBuild(tracker, generation, true))
}

func TestOutputPathChangeTrackerForeignFilesMovedAndLinked(t *testing.T) {
	ctrl := gomock.NewController(t)
	tracker := cd_vfs.NewOutputPathChangeTracker()
	root := mock.NewMockPrepopulatedDirectory(ctrl)
	foreign := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	tracker.EntryAdded(root, path.MustNewComponent("x"), fromLeaf(foreign), re_vfs.EntryMovedFromOtherHierarchy)

	// Moving it within the output path doesn't make it ours.
	tracker.EntryRemoved(root, path.MustNewComponent("x"), fromLeaf(foreign), true)
	tracker.EntryAdded(root, path.MustNewComponent("y"), fromLeaf(foreign), re_vfs.EntryMoved)
	_, ok := tracker.GetChangeCount()
	require.False(t, ok)

	// Neither does removing one of its names.
	tracker.EntryAdded(root, path.MustNewComponent("z"), fromLeaf(foreign), re_vfs.EntryLinked)
	tracker.EntryRemoved(root, path.MustNewComponent("y"), fromLeaf(foreign), false)
	_, ok = tracker.GetChangeCount()
	require.False(t, ok)

	tracker.EntryRemoved(root, path.MustNewComponent("z"), fromLeaf(foreign), false)
	_, ok = tracker.GetChangeCount()
	require.True(t, ok)
}

func TestOutputPathChangeTrackerFinalizedTree(t *testing.T) {
	ctrl := gomock.NewController(t)
	tracker := cd_vfs.NewOutputPathChangeTracker()
	root := mock.NewMockPrepopulatedDirectory(ctrl)
	bin := mock.NewMockPrepopulatedDirectory(ctrl)
	oldTree := mock.NewMockPrepopulatedDirectory(ctrl)
	oldBlobs := mock.NewMockPrepopulatedDirectory(ctrl)
	newTree := mock.NewMockPrepopulatedDirectory(ctrl)
	newBlobs := mock.NewMockPrepopulatedDirectory(ctrl)
	regular := func() re_vfs.PrepopulatedDirectoryChild {
		return fromLeaf(newLeafOfType(ctrl, filesystem.FileTypeRegularFile))
	}
	newBlob := newLeafOfType(ctrl, filesystem.FileTypeRegularFile)
	expectPresent(newBlobs, "new", newBlob)
	finalizeNewTree := func(generation uint64) {
		tracker.EntryAdded(bin, path.MustNewComponent("tree"), fromDirectory(newTree), re_vfs.EntryCreated)
		tracker.EntryAdded(newTree, path.MustNewComponent("blobs"), fromDirectory(newBlobs), re_vfs.EntryCreated)
		tracker.EntryAdded(newBlobs, path.MustNewComponent("new"), fromLeaf(newBlob), re_vfs.EntryCreated)
		tracker.Finalized(generation, []re_vfs.PrepopulatedDirectory{root, bin, newTree, newBlobs}, components("bin", "tree", "blobs", "new"), newBlob)
	}

	// Bazel removes an earlier version of a tree artifact, whose
	// files have names the new version doesn't have. Finalizing the
	// new version's files doesn't account for the old ones.
	generation := startBuild(tracker)
	tracker.EntryRemoved(oldBlobs, path.MustNewComponent("old"), regular(), false)
	tracker.EntryRemoved(oldTree, path.MustNewComponent("blobs"), fromDirectory(oldBlobs), false)
	tracker.EntryRemoved(bin, path.MustNewComponent("tree"), fromDirectory(oldTree), false)
	finalizeNewTree(generation)
	require.False(t, finishBuild(tracker, generation, true), "tree/blobs/old was not finalized again")

	// Finalizing the tree as a whole does.
	generation = startBuild(tracker)
	tracker.EntryRemoved(newBlobs, path.MustNewComponent("new"), regular(), false)
	tracker.EntryRemoved(newTree, path.MustNewComponent("blobs"), fromDirectory(newBlobs), false)
	tracker.EntryRemoved(bin, path.MustNewComponent("tree"), fromDirectory(newTree), false)
	finalizeNewTree(generation)
	tracker.FinalizedTree(generation, []re_vfs.PrepopulatedDirectory{root, bin}, components("bin", "tree"), newTree)
	require.True(t, finishBuild(tracker, generation, true))

	// So does finalizing it as a whole for files removed from the
	// tree's directory while it stays in place.
	generation = startBuild(tracker)
	tracker.EntryRemoved(newTree, path.MustNewComponent("old"), regular(), false)
	tracker.FinalizedTree(generation, []re_vfs.PrepopulatedDirectory{root, bin}, components("bin", "tree"), newTree)
	require.True(t, finishBuild(tracker, generation, true))

	// And for an empty tree whose directory is removed and isn't
	// created again.
	generation = startBuild(tracker)
	tracker.EntryRemoved(bin, path.MustNewComponent("empty"), fromDirectory(mock.NewMockPrepopulatedDirectory(ctrl)), false)
	tracker.FinalizedTree(generation, []re_vfs.PrepopulatedDirectory{root, bin}, components("bin", "empty"), mock.NewMockPrepopulatedDirectory(ctrl))
	require.True(t, finishBuild(tracker, generation, true))

	// It doesn't account for files outside the tree, even with
	// a name that starts with the tree's.
	generation = startBuild(tracker)
	tracker.EntryRemoved(bin, path.MustNewComponent("tree2"), regular(), false)
	tracker.FinalizedTree(generation, []re_vfs.PrepopulatedDirectory{root, bin}, components("bin", "tree"), newTree)
	require.False(t, finishBuild(tracker, generation, true), "bin/tree2 was not finalized again")

	// Nor for files removed from a directory in the tree that is
	// still present.
	generation = startBuild(tracker)
	tracker.EntryRemoved(newBlobs, path.MustNewComponent("old"), regular(), false)
	tracker.FinalizedTree(generation, []re_vfs.PrepopulatedDirectory{root, bin}, components("bin", "tree"), newTree)
	require.False(t, finishBuild(tracker, generation, true), "bin/tree/blobs/old was not finalized again")

	// A tree directly in the output path is tracked relative to
	// the output path's root directory.
	outputRoot := mock.NewMockPrepopulatedDirectory(ctrl)
	tracker.SetRootDirectory(outputRoot)
	generation = startBuild(tracker)
	tracker.EntryRemoved(oldTree, path.MustNewComponent("old"), regular(), false)
	tracker.EntryRemoved(outputRoot, path.MustNewComponent("tree"), fromDirectory(oldTree), false)
	tracker.FinalizedTree(generation, []re_vfs.PrepopulatedDirectory{root}, components("tree"), newTree)
	require.True(t, finishBuild(tracker, generation, true))
}
