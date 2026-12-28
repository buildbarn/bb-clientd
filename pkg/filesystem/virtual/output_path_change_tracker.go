package virtual

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
)

// OutputPathChangeTracker follows the changes made to an output path,
// so that StartBuild() can report that the output path still contains
// the results of the last build.
//
// Between builds, any change to an entry or to the contents of a file
// counts. Changes to permissions and other attributes aren't tracked.
// During a build, Bazel removes
// outputs before rerunning the actions that create them, and finalizes
// them afterwards. A regular file or symbolic link that was present
// when the build started and that is removed, replaced or moved during
// the build must therefore be finalized again before the build ends.
// So must a directory that was present when the build started and is
// removed, unless it is created again. A symbolic link that is created
// again with the same target needs no finalizing either, as Bazel
// doesn't finalize symbolic links whose targets it doesn't resolve.
// Otherwise, or if a file that was present when the build started is
// written to, or a directory that was present when the build started is
// moved or loses contents that were never loaded, the results of the
// build are not reported as unchanged.
//
// When the build finishes, every file that Bazel finalized during the
// build must still be present at its path, and must not have been
// written to since. A directory that contains such a file may not be
// removed or moved. A file is taken as it is when it is finalized: the
// digest that Bazel sends along isn't compared, so a write between
// Bazel computing the digest and finalizing the file goes unnoticed.
// When Bazel finalizes a symbolic link, the file it resolves to within
// the output path is finalized as well. Files outside the output path
// aren't tracked. Once Bazel finalized a tree artifact as a whole,
// nothing may be added to or removed from it during the same build.
//
// Files are tracked by the directory and name of their entry, not by
// the file itself, so that removing one of several hard links to a
// file is handled like removing any other entry.
//
// Bazel finalizes the outputs of an action before it stores the
// action's metadata in its action cache, and it finalizes the outputs
// of an action cache hit that it checked against the output path
// before relying on them. Regular files created during a build that
// Bazel didn't finalize, such as the files that hold the output of
// actions, may thus be removed during later builds without finalizing
// them again, provided that the build that created them was
// successful: if Bazel relies on such a file, it finalizes it first,
// and from then on its removal counts. This holds whether or not the
// results of the build that created them were accounted for. So may
// the directories created during such a build that don't contain files
// or tree artifacts that Bazel finalized.
//
// Files that are moved or linked into the output path from another
// directory hierarchy are written to through another file pool, which
// doesn't report to this tracker. As long as any of those is present,
// nothing is reported as unchanged. As the tracker can't tell which
// hierarchy a file that is linked into the output path belongs to, all
// hard links count as such.
type OutputPathChangeTracker struct {
	lock sync.Mutex
	root virtual.PrepopulatedDirectory
	// The number of changes made to the output path, and the number
	// of builds started. Writes to files created since the current
	// build started increment changeCount without picking up lock,
	// so that they don't contend on it. All other changes to these
	// fields are made while holding lock.
	changeCount atomic.Uint64
	generation  atomic.Uint64
	building    bool
	unaccounted bool
	// Number of entries that refer to each file moved or linked
	// here from another hierarchy, and those that are being moved
	// within this one. These are counted per leaf object. Leaves
	// that several entries share, like files backed by the CAS and
	// symbolic links, are immutable, so counting them together is
	// harmless.
	foreign map[virtual.LinkableLeaf]int
	moving  map[virtual.LinkableLeaf]int
	// Regular files and directories created during earlier builds
	// that Bazel didn't finalize.
	unfinalized map[entryKey]struct{}

	// State of the current build:
	//
	// - added: the entries created or moved here during the build.
	// - addedDirectories: where the directories created or moved
	//   during the build were added.
	// - finalized: the files that Bazel finalized, and the
	//   directories along their paths.
	// - finalizedTrees: the directories of the tree artifacts that
	//   Bazel finalized as a whole.
	// - removedDirectories: where the directories that were present
	//   when the build started were removed.
	// - pending: the entries that were present when the build
	//   started that still need to be finalized or created again,
	//   by the closest ancestor that hasn't been removed and the
	//   path relative to it.
	// - recreated: the entries created during the build that took
	//   the place of a pending entry.
	added                map[entryKey]addedEntry
	addedDirectories     map[virtual.PrepopulatedDirectory]location
	finalized            map[entryKey]finalizedLeaf
	finalizedDirectories map[virtual.PrepopulatedDirectory]struct{}
	finalizedTrees       map[virtual.PrepopulatedDirectory]struct{}
	removedDirectories   map[virtual.PrepopulatedDirectory]location
	pending              map[virtual.PrepopulatedDirectory]map[string]pendingEntry
	recreated            map[entryKey]recreatedEntry
}

type entryKey struct {
	directory virtual.PrepopulatedDirectory
	name      string
}

type addedEntry struct {
	regularFile bool
	directory   virtual.PrepopulatedDirectory
}

type location struct {
	parent virtual.PrepopulatedDirectory
	name   string
}

type finalizedLeaf struct {
	leaf     virtual.LinkableLeaf
	changeID uint64
}

type pendingKind int

const (
	// The entry needs to be finalized again.
	pendingFile pendingKind = iota
	// The entry needs to be finalized again, or created again as a
	// symbolic link with the same target.
	pendingSymlink
	// The entry needs to be created again as a directory, or
	// finalized as a tree artifact.
	pendingDirectory
)

type pendingEntry struct {
	kind          pendingKind
	symlinkTarget string
}

type recreatedEntry struct {
	directory    virtual.PrepopulatedDirectory
	relativePath string
	entry        pendingEntry
}

var _ virtual.ChangeObserver = (*OutputPathChangeTracker)(nil)

// NewOutputPathChangeTracker creates an OutputPathChangeTracker that
// is not tracking a build.
func NewOutputPathChangeTracker() *OutputPathChangeTracker {
	return &OutputPathChangeTracker{
		foreign:     map[virtual.LinkableLeaf]int{},
		moving:      map[virtual.LinkableLeaf]int{},
		unfinalized: map[entryKey]struct{}{},
	}
}

// SetRootDirectory sets the root directory of the output path, as it is
// passed to the methods of virtual.ChangeObserver. Callers of
// Finalized() may then pass any other object that gives access to it,
// such as an OutputPath.
func (t *OutputPathChangeTracker) SetRootDirectory(root virtual.PrepopulatedDirectory) {
	t.lock.Lock()
	defer t.lock.Unlock()
	t.root = root
}

type leafKind int

const (
	leafOther leafKind = iota
	leafRegularFile
	leafSymlink
	// A symbolic link whose target can't be obtained. It can only
	// be accounted for by finalizing it.
	leafSymlinkWithUnknownTarget
)

type leafInfo struct {
	kind          leafKind
	symlinkTarget string
	changeID      uint64
}

// getLeafInfo returns the properties of a leaf that the tracker uses.
// It must be called without holding the tracker's lock, as files report
// writes to the tracker while holding their own locks.
func getLeafInfo(leaf virtual.LinkableLeaf) leafInfo {
	var attributes virtual.Attributes
	leaf.VirtualGetAttributes(context.Background(), virtual.AttributesMaskChangeID|virtual.AttributesMaskFileType|virtual.AttributesMaskSymlinkTarget, &attributes)
	info := leafInfo{changeID: attributes.GetChangeID()}
	switch attributes.GetFileType() {
	case filesystem.FileTypeRegularFile:
		info.kind = leafRegularFile
	case filesystem.FileTypeSymlink:
		info.kind = leafSymlinkWithUnknownTarget
		if target, ok := attributes.GetSymlinkTarget(); ok {
			targetPath, scopeWalker := path.EmptyBuilder.Join(path.VoidScopeWalker)
			if err := path.Resolve(target, scopeWalker); err == nil {
				info.kind = leafSymlink
				info.symlinkTarget = targetPath.GetUNIXString()
			}
		}
	}
	return info
}

func (t *OutputPathChangeTracker) isCurrentBuild(generation uint64) bool {
	return t.building && generation == t.generation.Load()
}

// substituteRoot returns directories, with its first element replaced
// by the root directory set with SetRootDirectory().
func (t *OutputPathChangeTracker) substituteRoot(directories []virtual.PrepopulatedDirectory) []virtual.PrepopulatedDirectory {
	if t.root == nil {
		return directories
	}
	return append([]virtual.PrepopulatedDirectory{t.root}, directories[1:]...)
}

// resolve returns the directory and the path relative to it at which a
// pending entry is tracked: the closest ancestor that hasn't been
// removed during the build.
func (t *OutputPathChangeTracker) resolve(directory virtual.PrepopulatedDirectory, relativePath string) (virtual.PrepopulatedDirectory, string) {
	for {
		r, ok := t.removedDirectories[directory]
		if !ok {
			return directory, relativePath
		}
		directory, relativePath = r.parent, r.name+"/"+relativePath
	}
}

func (t *OutputPathChangeTracker) addPending(directory virtual.PrepopulatedDirectory, relativePath string, entry pendingEntry) {
	directory, relativePath = t.resolve(directory, relativePath)
	paths, ok := t.pending[directory]
	if !ok {
		paths = map[string]pendingEntry{}
		t.pending[directory] = paths
	}
	paths[relativePath] = entry
}

// clearPending removes the pending entry at the path that consists of
// the given components and, if tree is set, the pending entries
// underneath it.
func (t *OutputPathChangeTracker) clearPending(directories []virtual.PrepopulatedDirectory, components []path.Component, tree bool) {
	for i, directory := range directories {
		paths, ok := t.pending[directory]
		if !ok {
			continue
		}
		names := make([]string, 0, len(components)-i)
		for _, component := range components[i:] {
			names = append(names, component.String())
		}
		relativePath := strings.Join(names, "/")
		delete(paths, relativePath)
		if tree {
			prefix := relativePath + "/"
			for p := range paths {
				if strings.HasPrefix(p, prefix) {
					delete(paths, p)
				}
			}
		}
		if len(paths) == 0 {
			delete(t.pending, directory)
		}
	}
}

// clearRecreated removes the pending entry that an entry created
// during the build takes the place of, if the new entry is a directory
// and the pending one was a directory, or both are symbolic links with
// the same target.
func (t *OutputPathChangeTracker) clearRecreated(key entryKey, isDirectory bool, symlinkTarget string) {
	directory, relativePath := key.directory, key.name
	for {
		if paths, ok := t.pending[directory]; ok {
			if entry, ok := paths[relativePath]; ok {
				if (isDirectory && entry.kind == pendingDirectory) ||
					(!isDirectory && entry.kind == pendingSymlink && entry.symlinkTarget == symlinkTarget) {
					delete(paths, relativePath)
					if len(paths) == 0 {
						delete(t.pending, directory)
					}
					t.recreated[key] = recreatedEntry{
						directory:    directory,
						relativePath: relativePath,
						entry:        entry,
					}
				}
				return
			}
		}
		l, ok := t.addedDirectories[directory]
		if !ok {
			if l, ok = t.removedDirectories[directory]; !ok {
				return
			}
		}
		directory, relativePath = l.parent, l.name+"/"+relativePath
	}
}

// EntryAdded is called by the output path's directory hierarchy.
func (t *OutputPathChangeTracker) EntryAdded(directory virtual.PrepopulatedDirectory, name path.Component, child virtual.PrepopulatedDirectoryChild, reason virtual.EntryAddedReason) {
	childDirectory, leaf := child.GetPair()
	var info leafInfo
	if leaf != nil {
		info = getLeafInfo(leaf)
	}

	t.lock.Lock()
	defer t.lock.Unlock()
	t.changeCount.Add(1)
	key := entryKey{directory: directory, name: name.String()}
	delete(t.unfinalized, key)
	if leaf != nil {
		if n := t.moving[leaf]; reason == virtual.EntryMoved && n > 0 {
			// Moved here from elsewhere in this hierarchy.
			if n == 1 {
				delete(t.moving, leaf)
			} else {
				t.moving[leaf] = n - 1
			}
			t.foreign[leaf]++
		} else if reason == virtual.EntryMovedFromOtherHierarchy || reason == virtual.EntryLinked || t.foreign[leaf] > 0 {
			// Moved here from another hierarchy, or a hard
			// link to a file that may belong to one.
			t.foreign[leaf]++
		}
	}
	if !t.building {
		return
	}
	if t.isInFinalizedTree(directory) {
		// Bazel's metadata of the tree doesn't include it.
		t.unaccounted = true
	}
	t.added[key] = addedEntry{regularFile: info.kind == leafRegularFile, directory: childDirectory}
	if childDirectory != nil {
		t.addedDirectories[childDirectory] = location{parent: directory, name: key.name}
		if reason == virtual.EntryCreated {
			t.clearRecreated(key, true, "")
		}
	} else if info.kind == leafSymlink {
		t.clearRecreated(key, false, info.symlinkTarget)
	}
}

// EntryRemoved is called by the output path's directory hierarchy.
func (t *OutputPathChangeTracker) EntryRemoved(directory virtual.PrepopulatedDirectory, name path.Component, child virtual.PrepopulatedDirectoryChild, moved bool) {
	childDirectory, leaf := child.GetPair()
	var info leafInfo
	if leaf != nil {
		info = getLeafInfo(leaf)
	}

	t.lock.Lock()
	defer t.lock.Unlock()
	t.changeCount.Add(1)
	key := entryKey{directory: directory, name: name.String()}
	if n := t.foreign[leaf]; leaf != nil && n > 0 {
		if n == 1 {
			delete(t.foreign, leaf)
		} else {
			t.foreign[leaf] = n - 1
		}
		if moved {
			t.moving[leaf]++
		}
	}
	if _, ok := t.unfinalized[key]; ok {
		// Created during an earlier build, but not finalized.
		// Entries removed from a directory are still tracked
		// relative to it. A directory that is moved may contain
		// symbolic links whose targets Bazel stored without
		// finalizing them, which are no longer at their paths.
		delete(t.unfinalized, key)
		if moved && childDirectory != nil && t.building {
			t.unaccounted = true
		}
		return
	}
	if !t.building {
		return
	}
	if childDirectory != nil {
		if _, ok := t.finalizedDirectories[childDirectory]; ok {
			// Bazel finalized files in it during this
			// build, which are no longer at their paths.
			t.unaccounted = true
			return
		}
	}
	if _, ok := t.added[key]; ok {
		// Created or moved here during this build.
		if t.isInFinalizedTree(directory) {
			// Bazel finalized the tree that contained it,
			// which may include it without it having been
			// finalized on its own, like a symbolic link.
			t.unaccounted = true
			return
		}
		delete(t.added, key)
		if childDirectory != nil && !moved {
			delete(t.addedDirectories, childDirectory)
		}
		if r, ok := t.recreated[key]; ok {
			// It took the place of an entry that was
			// present when the build started.
			delete(t.recreated, key)
			t.addPending(r.directory, r.relativePath, r.entry)
		}
		return
	}
	if childDirectory != nil {
		if moved {
			// Its contents now live at other paths.
			t.unaccounted = true
			return
		}
		// Entries removed from it before or after the directory
		// itself are tracked relative to its parent.
		t.removedDirectories[childDirectory] = location{parent: directory, name: key.name}
		if paths, ok := t.pending[childDirectory]; ok {
			delete(t.pending, childDirectory)
			for p, entry := range paths {
				t.addPending(directory, key.name+"/"+p, entry)
			}
		}
		t.addPending(directory, key.name, pendingEntry{kind: pendingDirectory})
		return
	}
	switch info.kind {
	case leafRegularFile, leafSymlinkWithUnknownTarget:
		t.addPending(directory, key.name, pendingEntry{kind: pendingFile})
	case leafSymlink:
		t.addPending(directory, key.name, pendingEntry{kind: pendingSymlink, symlinkTarget: info.symlinkTarget})
	}
}

// isInFinalizedTree returns whether a directory is a tree artifact that
// Bazel finalized during the current build, or a directory created in
// one during the build.
func (t *OutputPathChangeTracker) isInFinalizedTree(directory virtual.PrepopulatedDirectory) bool {
	for {
		if _, ok := t.finalizedTrees[directory]; ok {
			return true
		}
		l, ok := t.addedDirectories[directory]
		if !ok {
			return false
		}
		directory = l.parent
	}
}

// InitialContentsDiscarded is called by the output path's directory
// hierarchy.
func (t *OutputPathChangeTracker) InitialContentsDiscarded(directory virtual.PrepopulatedDirectory) {
	t.lock.Lock()
	defer t.lock.Unlock()
	t.changeCount.Add(1)
	if t.building {
		if _, ok := t.addedDirectories[directory]; !ok {
			t.unaccounted = true
		}
	}
}

// StartBuild starts tracking a build. It returns an identifier of the
// build, to pass to the methods that report on it, the number of
// changes made to the output path so far, and whether that number is
// enough to tell whether it changed since a previous call to
// FinishBuild(). A build that is still tracked is no longer tracked
// afterwards, without its changes being accounted for.
func (t *OutputPathChangeTracker) StartBuild() (uint64, uint64, bool) {
	t.lock.Lock()
	defer t.lock.Unlock()
	// The generation is incremented before the change count is
	// read. A write that fileWritten() counts without holding the
	// lock is thus either part of the returned change count, or
	// sees the new generation.
	generation := t.generation.Add(1)
	t.building = true
	t.unaccounted = false
	t.added = map[entryKey]addedEntry{}
	t.addedDirectories = map[virtual.PrepopulatedDirectory]location{}
	t.finalized = map[entryKey]finalizedLeaf{}
	t.finalizedDirectories = map[virtual.PrepopulatedDirectory]struct{}{}
	t.finalizedTrees = map[virtual.PrepopulatedDirectory]struct{}{}
	t.removedDirectories = map[virtual.PrepopulatedDirectory]location{}
	t.pending = map[virtual.PrepopulatedDirectory]map[string]pendingEntry{}
	t.recreated = map[entryKey]recreatedEntry{}
	return generation, t.changeCount.Load(), t.noForeignFiles()
}

func (t *OutputPathChangeTracker) noForeignFiles() bool {
	return len(t.foreign) == 0 && len(t.moving) == 0
}

// Finalized records that Bazel finalized the file at the given path
// during the build with the given identifier. directories contains the
// directories along the path, starting with the root of the output
// path, and components the path's components, so that components[i] is
// the name of an entry in directories[i]. directories[0] may differ
// from the directory set with SetRootDirectory().
func (t *OutputPathChangeTracker) Finalized(generation uint64, directories []virtual.PrepopulatedDirectory, components []path.Component, leaf virtual.LinkableLeaf) {
	changeID := getLeafInfo(leaf).changeID

	t.lock.Lock()
	directories = t.substituteRoot(directories)
	last := len(directories) - 1
	key := entryKey{directory: directories[last], name: components[last].String()}
	// Bazel may store metadata of the file, even if this call
	// arrives after the build finished.
	t.deleteUnfinalized(directories, components)
	if !t.isCurrentBuild(generation) {
		t.lock.Unlock()
		return
	}
	t.finalized[key] = finalizedLeaf{leaf: leaf, changeID: changeID}
	for _, directory := range directories {
		t.finalizedDirectories[directory] = struct{}{}
	}
	t.clearPending(directories, components, false)
	t.lock.Unlock()
}

// CheckStillAtPath checks that a file or directory that was just
// reported to Finalized() or FinalizedTree() is still at the path at
// which it was looked up, with directories and components as passed to
// them. A directory along the path may have been moved after it was
// looked up, but before it was recorded as containing a finalized file
// or tree, which only makes moving it count from then on. It must not
// be called with locks of the output path's directories held.
func (t *OutputPathChangeTracker) CheckStillAtPath(generation uint64, directories []virtual.PrepopulatedDirectory, components []path.Component, expected virtual.PrepopulatedDirectoryChild) {
	for i, directory := range directories {
		want := expected
		if i+1 < len(directories) {
			want = virtual.PrepopulatedDirectoryChild{}.FromDirectory(directories[i+1])
		}
		if child, err := directory.LookupChild(components[i]); err != nil || child != want {
			t.FinalizedPathNotFound(generation)
			return
		}
	}
}

// deleteUnfinalized records that the entry at the path that consists
// of the given components and the directories that contain it are no
// longer unfinalized.
func (t *OutputPathChangeTracker) deleteUnfinalized(directories []virtual.PrepopulatedDirectory, components []path.Component) {
	for i, directory := range directories {
		delete(t.unfinalized, entryKey{directory: directory, name: components[i].String()})
	}
}

// FinalizedTree records that Bazel finalized the tree artifact at the
// given path as a whole during the build with the given identifier,
// with directories and components as for Finalized(). Entries that were
// present when the build started and that were removed from the tree's
// directory or from underneath its path don't need to be finalized
// again: they belonged to an earlier version of the tree. Bazel removes
// a tree's directories along with its files, so these are tracked
// relative to the tree's directory or one of its ancestors. Entries
// removed from a directory below the tree's directory that is still
// present are not covered, and still need to be finalized.
func (t *OutputPathChangeTracker) FinalizedTree(generation uint64, directories []virtual.PrepopulatedDirectory, components []path.Component, tree virtual.PrepopulatedDirectory) {
	t.lock.Lock()
	directories = t.substituteRoot(directories)
	t.deleteUnfinalized(directories, components)
	if !t.isCurrentBuild(generation) {
		t.lock.Unlock()
		return
	}
	for _, directory := range directories {
		t.finalizedDirectories[directory] = struct{}{}
	}
	t.finalizedDirectories[tree] = struct{}{}
	t.finalizedTrees[tree] = struct{}{}
	delete(t.pending, tree)
	t.clearPending(directories, components, true)
	t.lock.Unlock()
}

// FinalizedPathNotFound records that Bazel finalized a path at which
// no file, or no directory for a tree artifact, is present during the
// build with the given identifier.
func (t *OutputPathChangeTracker) FinalizedPathNotFound(generation uint64) {
	t.lock.Lock()
	defer t.lock.Unlock()
	if t.isCurrentBuild(generation) {
		t.unaccounted = true
	}
}

// FinishBuild stops tracking the build with the given identifier. It
// returns whether all changes made during the build are accounted for,
// and the number of changes made to the output path when the build
// finished, to compare with the number that StartBuild() returns for
// the next build. successful is whether Bazel reported the build as
// successful. Only then may the regular files and directories that
// the build created and Bazel didn't finalize be removed during later
// builds without finalizing them again, even if the changes made during
// the build are not accounted for.
func (t *OutputPathChangeTracker) FinishBuild(generation uint64, successful bool) (bool, uint64) {
	t.lock.Lock()
	if !t.isCurrentBuild(generation) {
		t.lock.Unlock()
		return false, 0
	}
	accounted := !t.unaccounted && len(t.pending) == 0 && t.noForeignFiles()
	if successful {
		for key, entry := range t.added {
			var ok bool
			if entry.regularFile {
				_, ok = t.finalized[key]
			} else if entry.directory != nil {
				_, ok = t.finalizedDirectories[entry.directory]
			} else {
				continue
			}
			if !ok {
				t.unfinalized[key] = struct{}{}
			}
		}
	}
	finalized := t.finalized
	changeCount := t.changeCount.Load()
	t.building = false
	t.added = nil
	t.addedDirectories = nil
	t.finalized = nil
	t.finalizedDirectories = nil
	t.finalizedTrees = nil
	t.removedDirectories = nil
	t.pending = nil
	t.recreated = nil
	t.lock.Unlock()

	if !accounted {
		return false, changeCount
	}

	// Check that the files Bazel finalized are still present and
	// unchanged. This also covers a file that was replaced while it
	// was being finalized. Changes made from here on are counted
	// against the next build.
	for key, f := range finalized {
		if !f.isPresent(key) {
			return false, changeCount
		}
	}
	return true, changeCount
}

func (f finalizedLeaf) isPresent(key entryKey) bool {
	child, err := key.directory.LookupChild(path.MustNewComponent(key.name))
	if err != nil {
		return false
	}
	if _, leaf := child.GetPair(); leaf != f.leaf {
		return false
	}
	return getLeafInfo(f.leaf).changeID == f.changeID
}

// GetChangeCount returns the number of changes made to the output
// path, and whether that number is enough to tell whether it changed:
// it isn't if files from another directory hierarchy are present.
func (t *OutputPathChangeTracker) GetChangeCount() (uint64, bool) {
	t.lock.Lock()
	defer t.lock.Unlock()
	return t.changeCount.Load(), t.noForeignFiles()
}

func (t *OutputPathChangeTracker) fileWritten(generation uint64) {
	if generation == t.generation.Load() {
		// Created since the current build started, if any.
		// Bazel writes to the files it creates.
		t.changeCount.Add(1)
		if generation == t.generation.Load() {
			return
		}
		// A build started meanwhile, which may not have
		// counted the write.
		t.lock.Lock()
		defer t.lock.Unlock()
		if t.building {
			t.unaccounted = true
		}
		return
	}

	t.lock.Lock()
	defer t.lock.Unlock()
	t.changeCount.Add(1)
	if t.building {
		// Written during a build, but created before it.
		t.unaccounted = true
	}
}

// NewFilePool returns a FilePool that creates files through another
// FilePool, and reports writes to and truncations of those files.
func (t *OutputPathChangeTracker) NewFilePool(base pool.FilePool) pool.FilePool {
	return &trackingFilePool{base: base, tracker: t}
}

type trackingFilePool struct {
	base    pool.FilePool
	tracker *OutputPathChangeTracker
}

func (p *trackingFilePool) NewFile(holeSource pool.HoleSource, size uint64) (filesystem.FileReadWriter, error) {
	f, err := p.base.NewFile(holeSource, size)
	if err != nil {
		return nil, err
	}
	return &trackingFile{FileReadWriter: f, tracker: p.tracker, generation: p.tracker.generation.Load()}, nil
}

type trackingFile struct {
	filesystem.FileReadWriter
	tracker    *OutputPathChangeTracker
	generation uint64
}

func (f *trackingFile) WriteAt(b []byte, off int64) (int, error) {
	f.tracker.fileWritten(f.generation)
	return f.FileReadWriter.WriteAt(b, off)
}

func (f *trackingFile) Truncate(size int64) error {
	f.tracker.fileWritten(f.generation)
	return f.FileReadWriter.Truncate(size)
}
