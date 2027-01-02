package virtual

import (
	"context"
	"strings"
	"sync"
	"syscall"

	cd_cas "github.com/buildbarn/bb-clientd/pkg/cas"
	re_cas "github.com/buildbarn/bb-remote-execution/pkg/cas"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-remote-execution/pkg/proto/bazeloutputservice"
	bazeloutputservicerev2 "github.com/buildbarn/bb-remote-execution/pkg/proto/bazeloutputservice/rev2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type buildState struct {
	id                 string
	digestFunction     digest.Function
	scopeWalkerFactory *path.VirtualRootScopeWalkerFactory

	// The identifier of the build in the output path's change
	// tracker, the change count that StartBuild() obtained from it,
	// and what StartBuild() reported, so that a retried call to
	// StartBuild() reports the same.
	trackerGeneration         uint64
	trackerChangeCount        uint64
	initialOutputPathContents *bazeloutputservice.InitialOutputPathContents
}

type outputPathState struct {
	buildState     *buildState
	rootDirectory  OutputPath
	casFileFactory virtual.CASFileFactory

	// Circular linked list, used by VirtualReadDir(). By only
	// inserting new output paths at the end and ensuring that
	// cookies are monotonically increasing, we can reliably perform
	// partial reads against this directory.
	previous     *outputPathState
	next         *outputPathState
	cookie       uint64
	outputBaseID path.Component

	// The ID of the last build that was finalized, and the output
	// path's change count right after doing so. If the change count
	// is still the same when the next build starts, the output path
	// still holds that build's results, and StartBuild() reports
	// this through InitialOutputPathContents. Cleared when a build
	// starts, so that a build that is never finalized can't be
	// reported.
	lastFinalizedBuildID  string
	changeCountAtFinalize uint64
}

// BazelOutputServiceDirectory is FUSE directory that acts as the
// top-level directory for Bazel Output Service. The Bazel Output
// Service can be used by build clients to efficiently populate a
// directory with build outputs.
//
// In addition to acting as a FUSE directory, this type also implements
// a gRPC server for the Bazel Output Service. This gRPC service can be
// used to start and finalize builds, but also to perform bulk creation
// and stat() operations.
//
// This implementation of the Bazel Output Service is relatively simple:
//
//   - There is no persistency of build information across restarts.
//   - No snapshotting of completed builds takes place, meaning that only
//     the results of the latest build of a given output base are exposed.
//   - Every output path is backed by an InMemoryPrepopulatedDirectory,
//     meaning that memory usage may be high.
//   - No automatic garbage collection of old output paths is performed.
//
// This implementation should eventually be extended to address the
// issues listed above.
type BazelOutputServiceDirectory struct {
	virtual.ReadOnlyDirectory

	handleAllocator                   virtual.StatefulHandleAllocator
	handle                            virtual.StatefulDirectoryHandle
	outputPathFactory                 OutputPathFactory
	bareContentAddressableStorage     blobstore.BlobAccess
	retryingContentAddressableStorage blobstore.BlobAccess
	directoryFetcher                  re_cas.DirectoryFetcher
	symlinkFactory                    virtual.SymlinkFactory
	maximumTreeSizeBytes              int64

	lock          sync.Mutex
	changeID      uint64
	outputBaseIDs map[path.Component]*outputPathState
	buildIDs      map[string]*outputPathState
	outputPaths   outputPathState

	busyOutputBaseIDsLock sync.Mutex
	busyOutputBaseIDs     map[path.Component]<-chan struct{}
}

var (
	_ virtual.Directory                           = &BazelOutputServiceDirectory{}
	_ bazeloutputservice.BazelOutputServiceServer = &BazelOutputServiceDirectory{}
)

// NewBazelOutputServiceDirectory creates a new instance of
// BazelOutputServiceDirectory.
func NewBazelOutputServiceDirectory(handleAllocator virtual.StatefulHandleAllocator, outputPathFactory OutputPathFactory, bareContentAddressableStorage, retryingContentAddressableStorage blobstore.BlobAccess, directoryFetcher re_cas.DirectoryFetcher, symlinkFactory virtual.SymlinkFactory, maximumTreeSizeBytes int64) *BazelOutputServiceDirectory {
	d := &BazelOutputServiceDirectory{
		handleAllocator:                   handleAllocator,
		outputPathFactory:                 outputPathFactory,
		bareContentAddressableStorage:     bareContentAddressableStorage,
		retryingContentAddressableStorage: retryingContentAddressableStorage,
		directoryFetcher:                  directoryFetcher,
		symlinkFactory:                    symlinkFactory,
		maximumTreeSizeBytes:              maximumTreeSizeBytes,

		outputBaseIDs: map[path.Component]*outputPathState{},
		buildIDs:      map[string]*outputPathState{},

		busyOutputBaseIDs: map[path.Component]<-chan struct{}{},
	}
	d.handle = handleAllocator.New().AsStatefulDirectory(d)
	d.outputPaths.previous = &d.outputPaths
	d.outputPaths.next = &d.outputPaths
	return d
}

// acquireOutputBase serializes lifecycle calls, including calls for bases
// that do not have an output path yet. Waiting does not hold the registry lock.
func (d *BazelOutputServiceDirectory) acquireOutputBase(ctx context.Context, outputBaseID path.Component) (func(), error) {
	for {
		d.busyOutputBaseIDsLock.Lock()
		if busy, ok := d.busyOutputBaseIDs[outputBaseID]; ok {
			d.busyOutputBaseIDsLock.Unlock()
			select {
			case <-busy:
				continue
			case <-ctx.Done():
				return nil, util.StatusFromContext(ctx)
			}
		}

		busy := make(chan struct{})
		d.busyOutputBaseIDs[outputBaseID] = busy
		d.busyOutputBaseIDsLock.Unlock()

		return func() {
			d.busyOutputBaseIDsLock.Lock()
			delete(d.busyOutputBaseIDs, outputBaseID)
			close(busy)
			d.busyOutputBaseIDsLock.Unlock()
		}, nil
	}
}

// Clean all build outputs associated with a single output base.
func (d *BazelOutputServiceDirectory) Clean(ctx context.Context, request *bazeloutputservice.CleanRequest) (*bazeloutputservice.CleanResponse, error) {
	outputBaseID, ok := path.NewComponent(request.OutputBaseId)
	if !ok {
		return nil, status.Error(codes.InvalidArgument, "Output base ID is not a valid filename")
	}

	release, err := d.acquireOutputBase(ctx, outputBaseID)
	if err != nil {
		return nil, err
	}
	defer release()

	d.lock.Lock()
	outputPathState, ok := d.outputBaseIDs[outputBaseID]
	d.lock.Unlock()
	if ok {
		// Remove all data stored inside the output path. This
		// must be done without holding the directory lock, as
		// NotifyRemoval() calls generated by the output path
		// could deadlock otherwise.
		if err := outputPathState.rootDirectory.RemoveAllChildren(true); err != nil {
			return nil, err
		}

		d.lock.Lock()
		if outputPathState == d.outputBaseIDs[outputBaseID] {
			delete(d.outputBaseIDs, outputBaseID)
			outputPathState.previous.next = outputPathState.next
			outputPathState.next.previous = outputPathState.previous
			d.changeID++
			if buildState := outputPathState.buildState; buildState != nil {
				delete(d.buildIDs, buildState.id)
				outputPathState.buildState = nil
			}
		}
		d.lock.Unlock()

		d.handle.NotifyRemoval(outputBaseID)
	} else if err := d.outputPathFactory.Clean(outputBaseID); err != nil {
		// This output path hasn't been accessed since startup.
		// It may be the case that there is persistent state
		// associated with this output path, so make sure that
		// is removed as well.
		return nil, err
	}
	return &bazeloutputservice.CleanResponse{}, nil
}

// findMissingAndRemove is called during StartBuild() to remove a single
// batch of files from the output path that are no longer present in the
// Content Addressable Storage.
func (d *BazelOutputServiceDirectory) findMissingAndRemove(ctx context.Context, queue map[digest.Digest][]func() error) error {
	set := digest.NewSetBuilder(len(queue))
	for digest := range queue {
		set.Add(digest)
	}
	missing, err := d.bareContentAddressableStorage.FindMissing(ctx, set.Build())
	if err != nil {
		return util.StatusWrap(err, "Failed to find missing blobs")
	}
	for _, digest := range missing.Items() {
		for _, removeFunc := range queue[digest] {
			if err := removeFunc(); err != nil {
				return util.StatusWrapf(err, "Failed to remove file with digest %#v", digest.String())
			}
		}
	}
	return nil
}

// filterMissingChildren is called during StartBuild() to traverse over
// all files in the output path, calling FindMissingBlobs() on them to
// ensure that they will not disappear during the build. Any files that
// are missing are removed from the output path.
func (d *BazelOutputServiceDirectory) filterMissingChildren(ctx context.Context, rootDirectory virtual.PrepopulatedDirectory, digestFunction digest.Function) error {
	queue := map[digest.Digest][]func() error{}
	var savedErr error
	if err := rootDirectory.FilterChildren(func(node virtual.InitialChild, removeFunc virtual.ChildRemover) bool {
		// Obtain the transitive closure of digests on which
		// this file or directory depends.
		p := virtual.ApplyGetContainingDigests{Context: ctx}
		if !node.GetNode().VirtualApply(&p) {
			// This node type does not depend on any digests, e.g. a file in the
			// file pool.
			return true
		}
		if p.Err != nil {
			// Can't compute the set of digests underneath
			// this directory. Remove the directory
			// entirely.
			if status.Code(p.Err) != codes.NotFound {
				savedErr = p.Err
				return false
			}
			if err := removeFunc(); err != nil {
				savedErr = util.StatusWrap(err, "Failed to remove non-existent directory")
				return false
			}
			return true
		}

		// Remove files that use a different instance name or
		// digest function. It may be technically valid to
		// retain these, but it comes at the cost of requiring
		// the build client to copy files between clusters, or
		// reupload them with a different hash. This may be
		// slower than requiring a rebuild.
		for _, blobDigest := range p.ContainingDigests.Items() {
			if !blobDigest.UsesDigestFunction(digestFunction) {
				if err := removeFunc(); err != nil {
					savedErr = util.StatusWrapf(err, "Failed to remove file with different instance name or digest function with digest %#v", blobDigest.String())
					return false
				}
				return true
			}
		}

		for _, blobDigest := range p.ContainingDigests.Items() {
			if len(queue) >= blobstore.RecommendedFindMissingDigestsCount {
				// Maximum number of digests reached.
				savedErr = d.findMissingAndRemove(ctx, queue)
				if savedErr != nil {
					return false
				}
				queue = map[digest.Digest][]func() error{}
			}
			queue[blobDigest] = append(queue[blobDigest], removeFunc)
		}
		return true
	}); err != nil {
		return err
	}
	if savedErr != nil {
		return savedErr
	}

	// Process the final batch of files.
	if len(queue) > 0 {
		return d.findMissingAndRemove(ctx, queue)
	}
	return nil
}

// StartBuild is called by a build client to indicate that a new build
// in a given output base is starting.
func (d *BazelOutputServiceDirectory) StartBuild(ctx context.Context, request *bazeloutputservice.StartBuildRequest) (*bazeloutputservice.StartBuildResponse, error) {
	// Compute the full output path and the output path suffix. The
	// former needs to be used by us, while the latter is
	// communicated back to the client.
	outputPath, scopeWalker := path.EmptyBuilder.Join(path.NewAbsoluteScopeWalker(path.VoidComponentWalker))
	if err := path.Resolve(path.UNIXFormat.NewParser(request.OutputPathPrefix), scopeWalker); err != nil {
		return nil, util.StatusWrap(err, "Failed to resolve output path prefix")
	}
	outputPathSuffix, scopeWalker := path.EmptyBuilder.Join(path.VoidScopeWalker)
	outputPath, scopeWalker = outputPath.Join(scopeWalker)
	outputBaseID, ok := path.NewComponent(request.OutputBaseId)
	if !ok {
		return nil, status.Error(codes.InvalidArgument, "Output base ID is not a valid filename")
	}
	componentWalker, err := scopeWalker.OnRelative()
	if err != nil {
		return nil, util.StatusWrap(err, "Failed to resolve output path")
	}
	if _, err := componentWalker.OnTerminal(outputBaseID); err != nil {
		return nil, util.StatusWrap(err, "Failed to resolve output path")
	}

	// Create a virtual root based on the output path and provided
	// aliases. This will be used to properly resolve targets of
	// symbolic links stored in the output path.
	scopeWalkerFactory, err := path.NewVirtualRootScopeWalkerFactory(outputPath, request.OutputPathAliases)
	if err != nil {
		return nil, err
	}

	var args bazeloutputservicerev2.StartBuildArgs
	if err := request.Args.UnmarshalTo(&args); err != nil {
		return nil, util.StatusWrap(err, "Failed to unmarshal start build arguments")
	}

	instanceName, err := digest.NewInstanceName(args.InstanceName)
	if err != nil {
		return nil, util.StatusWrapf(err, "Failed to parse instance name %#v", args.InstanceName)
	}
	digestFunction, err := instanceName.GetDigestFunction(args.DigestFunction, 0)
	if err != nil {
		return nil, err
	}

	release, err := d.acquireOutputBase(ctx, outputBaseID)
	if err != nil {
		return nil, err
	}
	defer release()

	d.lock.Lock()
	state, retried := d.buildIDs[request.BuildId]
	if !retried {
		state, ok = d.outputBaseIDs[outputBaseID]
		if ok {
			if buildState := state.buildState; buildState != nil {
				// A previous build is running that wasn't
				// finalized properly. Forcefully finalize it.
				delete(d.buildIDs, buildState.id)
				state.buildState = nil
			}
		} else {
			d.lock.Unlock()
			// No previous builds have been run for this
			// output base. Create a new output path.
			//
			// TODO: This should not use DefaultErrorLogger.
			// Instead, we should capture errors, so that we
			// can propagate them back to the build client.
			// This allows the client to retry, or at least
			// display the error immediately, so that users
			// don't need to check logs.
			errorLogger := util.DefaultErrorLogger
			casFileFactory := virtual.NewStatelessHandleAllocatingCASFileFactory(
				virtual.NewBlobAccessCASFileFactory(
					context.Background(),
					d.retryingContentAddressableStorage,
					errorLogger,
				),
				d.handleAllocator.New(),
			)
			rootDirectory := d.outputPathFactory.StartInitialBuild(outputBaseID, casFileFactory, digestFunction, errorLogger)

			d.lock.Lock()
			state = &outputPathState{
				rootDirectory:  rootDirectory,
				casFileFactory: casFileFactory,

				previous:     d.outputPaths.previous,
				next:         &d.outputPaths,
				cookie:       d.changeID,
				outputBaseID: outputBaseID,
			}
			d.outputBaseIDs[outputBaseID] = state
			state.previous.next = state
			state.next.previous = state
			d.changeID++
		}

		// Register the new build ID. StageArtifacts() and BatchStat()
		// requests are admitted once this lifecycle call releases the base.
		state.buildState = &buildState{
			id:                 request.BuildId,
			digestFunction:     digestFunction,
			scopeWalkerFactory: scopeWalkerFactory,
		}
		d.buildIDs[request.BuildId] = state
	}
	d.lock.Unlock()

	// Call ContentAddressableStorage.FindMissingBlobs() on all of
	// the files and tree objects contained within the output path,
	// so that we have the certainty that they don't disappear
	// during the build. Remove all of the files and directories
	// that are missing, so that the client can detect their absence
	// and rebuild them.
	if err := d.filterMissingChildren(ctx, state.rootDirectory, digestFunction); err != nil {
		return nil, util.StatusWrap(err, "Failed to filter contents of the output path")
	}

	response := &bazeloutputservice.StartBuildResponse{
		OutputPathSuffix: outputPathSuffix.GetUNIXString(),
	}

	// Report that the output path is identical to the results of
	// the last finalized build if nothing has changed since,
	// including files that filterMissingChildren() just removed.
	// Any change means that InitialOutputPathContents is left
	// unset, which the protocol permits. Changes made from here on
	// are made during this build.
	tracker := state.rootDirectory.GetChangeTracker()
	if tracker == nil {
		return response, nil
	}
	d.lock.Lock()
	buildState := state.buildState
	d.lock.Unlock()
	if retried && buildState.trackerGeneration != 0 {
		// The tracker already tracks this build. Report the same
		// as before, unless the output path changed since, for
		// example because filterMissingChildren() removed files.
		if changeCount, ok := tracker.GetChangeCount(); ok && changeCount == buildState.trackerChangeCount {
			response.InitialOutputPathContents = buildState.initialOutputPathContents
		}
		return response, nil
	}
	d.lock.Lock()
	lastFinalizedBuildID, changeCountAtFinalize := state.lastFinalizedBuildID, state.changeCountAtFinalize
	state.lastFinalizedBuildID = ""
	d.lock.Unlock()
	generation, changeCount, ok := tracker.StartBuild()
	if ok && lastFinalizedBuildID != "" && changeCount == changeCountAtFinalize {
		response.InitialOutputPathContents = &bazeloutputservice.InitialOutputPathContents{
			BuildId: lastFinalizedBuildID,
		}
	}
	d.lock.Lock()
	buildState.trackerGeneration = generation
	buildState.trackerChangeCount = changeCount
	buildState.initialOutputPathContents = response.InitialOutputPathContents
	d.lock.Unlock()
	return response, nil
}

// getOutputPathAndBuildState returns the state objects associated with
// a given build ID, rejecting StageArtifacts() and BatchStat() requests
// while a lifecycle call owns the output base.
func (d *BazelOutputServiceDirectory) getOutputPathAndBuildState(buildID string) (*outputPathState, *buildState, error) {
	d.lock.Lock()
	defer d.lock.Unlock()

	outputPathState, ok := d.buildIDs[buildID]
	if !ok {
		return nil, nil, status.Error(codes.FailedPrecondition, "Build ID is not associated with any running build")
	}
	d.busyOutputBaseIDsLock.Lock()
	_, busy := d.busyOutputBaseIDs[outputPathState.outputBaseID]
	d.busyOutputBaseIDsLock.Unlock()
	if busy {
		return nil, nil, status.Error(codes.FailedPrecondition, "Output base is currently finalizing a build or getting cleaned")
	}
	return outputPathState, outputPathState.buildState, nil
}

// parentDirectoryCreatingComponentWalker is an implementation of
// ComponentWalker that is used by StageArtifacts() to resolve the
// parent directory of the path where a file, directory or symlink needs
// to be created.
type parentDirectoryCreatingComponentWalker struct {
	path.TerminalNameTrackingComponentWalker
	stack util.NonEmptyStack[virtual.PrepopulatedDirectory]
}

func (cw *parentDirectoryCreatingComponentWalker) OnDirectory(name path.Component) (path.GotDirectoryOrSymlink, error) {
	child, err := cw.stack.Peek().CreateAndEnterPrepopulatedDirectory(name)
	if err != nil {
		return nil, err
	}
	cw.stack.Push(child)
	return path.GotDirectory{
		Child:        cw,
		IsReversible: true,
	}, nil
}

func (cw *parentDirectoryCreatingComponentWalker) OnUp() (path.ComponentWalker, error) {
	if _, ok := cw.stack.PopSingle(); !ok {
		return nil, status.Error(codes.InvalidArgument, "Path resolves to a location outside the output path")
	}
	return cw, nil
}

func (d *BazelOutputServiceDirectory) stageSingleArtifact(ctx context.Context, artifact *bazeloutputservice.StageArtifactsRequest_Artifact, outputPathState *outputPathState, buildState *buildState) error {
	// Resolve the parent directory and filename of the artifact to create.
	outputParentCreator := parentDirectoryCreatingComponentWalker{
		stack: util.NewNonEmptyStack[virtual.PrepopulatedDirectory](outputPathState.rootDirectory),
	}
	if err := path.Resolve(path.UNIXFormat.NewParser(artifact.Path), path.NewRelativeScopeWalker(&outputParentCreator)); err != nil {
		return util.StatusWrap(err, "Failed to resolve path")
	}
	name := outputParentCreator.TerminalName
	if name == nil {
		return status.Errorf(codes.InvalidArgument, "Path resolves to a directory")
	}

	anyLocator, err := artifact.Locator.UnmarshalNew()
	if err != nil {
		return util.StatusWrapWithCode(err, codes.InvalidArgument, "Failed to unmarshal locator")
	}
	switch locator := anyLocator.(type) {
	case *bazeloutputservicerev2.FileArtifactLocator:
		// Client wants to create a lazy loading file.
		childDigest, err := buildState.digestFunction.NewDigestFromProto(locator.Digest)
		if err != nil {
			return util.StatusWrap(err, "Invalid digest")
		}

		return outputParentCreator.stack.Peek().CreateChildren(
			map[path.Component]virtual.InitialChild{
				*name: virtual.InitialChild{}.FromLeaf(
					outputPathState.casFileFactory.LookupFile(
						childDigest,
						/* isExecutable = */ true,
						/* fileReadMonitorFactory = */ nil,
					),
				),
			},
			/* overwrite = */ true,
		)
	case *bazeloutputservicerev2.TreeArtifactLocator:
		// Client wants to create a lazy loading directory.
		childDigest, err := buildState.digestFunction.NewDigestFromProto(locator.TreeDigest)
		if err != nil {
			return util.StatusWrap(err, "Invalid tree digest")
		}
		if sizeBytes := childDigest.GetSizeBytes(); sizeBytes > d.maximumTreeSizeBytes {
			return status.Errorf(codes.InvalidArgument, "Directory is %d bytes in size, which exceeds the permitted maximum of %d bytes", sizeBytes, d.maximumTreeSizeBytes)
		}
		var rootDirectoryDigest *digest.Digest
		if locator.RootDirectoryDigest != nil {
			d, err := buildState.digestFunction.NewDigestFromProto(locator.RootDirectoryDigest)
			if err != nil {
				return util.StatusWrap(err, "Invalid root directory digest")
			}
			rootDirectoryDigest = &d
		}

		return outputParentCreator.stack.Peek().CreateChildren(
			map[path.Component]virtual.InitialChild{
				*name: virtual.InitialChild{}.FromDirectory(
					virtual.NewCASInitialContentsFetcher(
						context.Background(),
						cd_cas.NewTreeDirectoryWalker(d.directoryFetcher, childDigest, rootDirectoryDigest),
						outputPathState.casFileFactory,
						d.symlinkFactory,
						buildState.digestFunction,
					),
				),
			},
			/* overwrite = */ true,
		)
	default:
		return status.Error(codes.InvalidArgument, "Locator is of an unknown type")
	}
}

// StageArtifacts can be called by a build client to create files and
// directories.
//
// Because files and directories are provided in the form of REv2
// digests, this implementation is capable of creating files and
// directories whose contents get loaded from the Content Addressable
// Storage lazily.
func (d *BazelOutputServiceDirectory) StageArtifacts(ctx context.Context, request *bazeloutputservice.StageArtifactsRequest) (*bazeloutputservice.StageArtifactsResponse, error) {
	outputPathState, buildState, err := d.getOutputPathAndBuildState(request.BuildId)
	if err != nil {
		return nil, err
	}

	responses := make([]*bazeloutputservice.StageArtifactsResponse_Response, 0, len(request.Artifacts))
	for _, artifact := range request.Artifacts {
		responses = append(
			responses,
			&bazeloutputservice.StageArtifactsResponse_Response{
				Status: status.Convert(d.stageSingleArtifact(ctx, artifact, outputPathState, buildState)).Proto(),
			},
		)
	}
	return &bazeloutputservice.StageArtifactsResponse{
		Responses: responses,
	}, nil
}

// statWalker is an implementation of ScopeWalker and ComponentWalker
// that is used by BatchStat() to resolve the file or directory
// corresponding to a requested path. It is capable of expanding
// symbolic links, if encountered.
type statWalker struct {
	context        context.Context
	digestFunction *digest.Function

	stack util.NonEmptyStack[virtual.PrepopulatedDirectory]
	stat  *bazeloutputservice.BatchStatResponse_Stat
}

func (cw *statWalker) OnAbsolute() (path.ComponentWalker, error) {
	cw.stack.PopAll()
	return cw.OnRelative()
}

func (cw *statWalker) OnRelative() (path.ComponentWalker, error) {
	// Currently in a known directory.
	cw.stat = &bazeloutputservice.BatchStatResponse_Stat{
		Type: &bazeloutputservice.BatchStatResponse_Stat_Directory_{},
	}
	return cw, nil
}

func (cw *statWalker) OnDriveLetter(driveLetter rune) (path.ComponentWalker, error) {
	return nil, status.Error(codes.Unimplemented, "Drive letters not supported")
}

func (cw *statWalker) OnDirectory(name path.Component) (path.GotDirectoryOrSymlink, error) {
	child, err := cw.stack.Peek().LookupChild(name)
	if err != nil {
		return nil, err
	}

	directory, leaf := child.GetPair()
	if directory != nil {
		// Got a directory.
		cw.stack.Push(directory)
		return path.GotDirectory{
			Child:        cw,
			IsReversible: true,
		}, nil
	}

	var attributes virtual.Attributes
	leaf.VirtualGetAttributes(cw.context, virtual.AttributesMaskSymlinkTarget, &attributes)
	target, ok := attributes.GetSymlinkTarget()
	if !ok {
		return nil, syscall.ENOTDIR
	}

	// Got a symbolic link in the middle of a path. Those should
	// always be followed.
	cw.stat = &bazeloutputservice.BatchStatResponse_Stat{}
	return path.GotSymlink{
		Parent: cw,
		Target: target,
	}, nil
}

func (cw *statWalker) OnTerminal(name path.Component) (*path.GotSymlink, error) {
	child, err := cw.stack.Peek().LookupChild(name)
	if err != nil {
		return nil, err
	}

	directory, leaf := child.GetPair()
	if directory != nil {
		// Got a directory. The existing Stat is sufficient.
		cw.stack.Push(directory)
		return nil, nil
	}

	p := virtual.ApplyGetBazelOutputServiceStat{
		DigestFunction: cw.digestFunction,
	}
	if !leaf.VirtualApply(&p) {
		panic("output path contains leaves that don't support ApplyGetBazelOutputServiceStat")
	}
	if p.Err != nil {
		return nil, p.Err
	}
	cw.stat = p.Stat
	return nil, nil
}

func (cw *statWalker) OnShare(server, share string) (path.ComponentWalker, error) {
	return nil, status.Error(codes.Unimplemented, "Shares not supported")
}

func (cw *statWalker) OnUp() (path.ComponentWalker, error) {
	if _, ok := cw.stack.PopSingle(); !ok {
		cw.stat = &bazeloutputservice.BatchStatResponse_Stat{}
		return path.VoidComponentWalker, nil
	}
	return cw, nil
}

// BatchStat can be called by a build client to obtain the status of
// files and directories.
//
// Calling this method over gRPC may be far more efficient than
// obtaining this information through the FUSE file system, as batching
// significantly reduces the amount of context switching. It also
// prevents the computation of digests for files for which the digest is
// already known.
func (d *BazelOutputServiceDirectory) BatchStat(ctx context.Context, request *bazeloutputservice.BatchStatRequest) (*bazeloutputservice.BatchStatResponse, error) {
	outputPathState, buildState, err := d.getOutputPathAndBuildState(request.BuildId)
	if err != nil {
		return nil, err
	}

	response := bazeloutputservice.BatchStatResponse{
		Responses: make([]*bazeloutputservice.BatchStatResponse_StatResponse, 0, len(request.Paths)),
	}
	for _, statPath := range request.Paths {
		statWalker := statWalker{
			context:        ctx,
			digestFunction: &buildState.digestFunction,
			stack:          util.NewNonEmptyStack[virtual.PrepopulatedDirectory](outputPathState.rootDirectory),
			stat:           &bazeloutputservice.BatchStatResponse_Stat{},
		}
		resolvedPath, scopeWalker := path.EmptyBuilder.Join(
			buildState.scopeWalkerFactory.New(path.NewLoopDetectingScopeWalker(&statWalker)),
		)
		if err := path.Resolve(path.UNIXFormat.NewParser(statPath), scopeWalker); err == syscall.ENOENT {
			// Path does not exist.
			response.Responses = append(response.Responses, &bazeloutputservice.BatchStatResponse_StatResponse{})
		} else if err != nil {
			// Some other error occurred.
			return nil, util.StatusWrapf(err, "Failed to resolve path %#v beyond %#v", statPath, resolvedPath.GetUNIXString())
		} else {
			response.Responses = append(response.Responses, &bazeloutputservice.BatchStatResponse_StatResponse{
				Stat: statWalker.stat,
			})
		}
	}
	return &response, nil
}

// FinalizeArtifacts can be called by a build client to indicate that
// files are no longer expected to be modified by the build client. If
// the file is modified after finalization, it may be reported through
// InitialOutputPathContents.
func (d *BazelOutputServiceDirectory) FinalizeArtifacts(ctx context.Context, request *bazeloutputservice.FinalizeArtifactsRequest) (*bazeloutputservice.FinalizeArtifactsResponse, error) {
	d.lock.Lock()
	outputPathState, ok := d.buildIDs[request.BuildId]
	var generation uint64
	var buildState *buildState
	if ok {
		buildState = outputPathState.buildState
		generation = buildState.trackerGeneration
	}
	d.lock.Unlock()
	if !ok {
		return nil, status.Errorf(codes.FailedPrecondition, "Build ID %#v is not associated with any running build", request.BuildId)
	}

	// Let the change tracker know that Bazel vouches for these
	// files, so that it may account for them having been removed
	// and recreated during the build.
	tracker := outputPathState.rootDirectory.GetChangeTracker()
	if tracker == nil {
		return &bazeloutputservice.FinalizeArtifactsResponse{}, nil
	}
	for _, artifact := range request.Artifacts {
		// A tree artifact is finalized as a whole, in addition to
		// its files. Its digests aren't needed here.
		var isTree bool
		if artifact.Locator != nil {
			isTree = artifact.Locator.MessageIs((*bazeloutputservicerev2.TreeArtifactLocator)(nil))
		}
		directories, components, leaf, tree, ok := lookupFinalizedPath(outputPathState.rootDirectory, artifact.Path)
		switch {
		case ok && isTree && tree != nil:
			tracker.FinalizedTree(generation, directories, components, tree)
			tracker.CheckStillAtPath(generation, directories, components, virtual.PrepopulatedDirectoryChild{}.FromDirectory(tree))
		case ok && !isTree && leaf != nil:
			tracker.Finalized(generation, directories, components, leaf)
			tracker.CheckStillAtPath(generation, directories, components, virtual.PrepopulatedDirectoryChild{}.FromLeaf(leaf))
			if isSymlink(ctx, leaf) {
				// Bazel's metadata of the file is that of
				// the file the symbolic link resolves to.
				d.finalizeSymlinkTarget(ctx, tracker, generation, outputPathState.rootDirectory, buildState, artifact.Path)
			}
		default:
			tracker.FinalizedPathNotFound(generation)
		}
	}
	return &bazeloutputservice.FinalizeArtifactsResponse{}, nil
}

func isSymlink(ctx context.Context, leaf virtual.LinkableLeaf) bool {
	var attributes virtual.Attributes
	leaf.VirtualGetAttributes(ctx, virtual.AttributesMaskFileType, &attributes)
	return attributes.GetFileType() == filesystem.FileTypeSymlink
}

// finalizeSymlinkTarget reports the file that a finalized symbolic link
// resolves to as finalized as well, if it is within the output path.
func (d *BazelOutputServiceDirectory) finalizeSymlinkTarget(ctx context.Context, tracker *OutputPathChangeTracker, generation uint64, root virtual.PrepopulatedDirectory, buildState *buildState, p string) {
	w := finalizedTargetWalker{
		context:     ctx,
		directories: []virtual.PrepopulatedDirectory{root},
	}
	_, scopeWalker := path.EmptyBuilder.Join(
		buildState.scopeWalkerFactory.New(path.NewLoopDetectingScopeWalker(&w)),
	)
	if err := path.Resolve(path.UNIXFormat.NewParser(p), scopeWalker); err != nil || w.isDirectory {
		tracker.FinalizedPathNotFound(generation)
	} else if w.leaf != nil {
		tracker.Finalized(generation, w.directories, w.components, w.leaf)
		tracker.CheckStillAtPath(generation, w.directories, w.components, virtual.PrepopulatedDirectoryChild{}.FromLeaf(w.leaf))
	}
}

// finalizedTargetWalker is an implementation of ScopeWalker and
// ComponentWalker that resolves a path within the output path,
// following symbolic links. It leaves leaf unset if the path resolves
// to something outside the output path.
type finalizedTargetWalker struct {
	context     context.Context
	directories []virtual.PrepopulatedDirectory
	components  []path.Component
	leaf        virtual.LinkableLeaf
	isDirectory bool
}

func (cw *finalizedTargetWalker) OnAbsolute() (path.ComponentWalker, error) {
	cw.directories = cw.directories[:1]
	cw.components = cw.components[:0]
	return cw, nil
}

func (cw *finalizedTargetWalker) OnRelative() (path.ComponentWalker, error) {
	return cw, nil
}

func (cw *finalizedTargetWalker) OnDriveLetter(driveLetter rune) (path.ComponentWalker, error) {
	return nil, status.Error(codes.Unimplemented, "Drive letters not supported")
}

func (cw *finalizedTargetWalker) OnShare(server, share string) (path.ComponentWalker, error) {
	return nil, status.Error(codes.Unimplemented, "Shares not supported")
}

func (cw *finalizedTargetWalker) lookup(name path.Component) (virtual.PrepopulatedDirectory, virtual.LinkableLeaf, path.Parser, error) {
	child, err := cw.directories[len(cw.directories)-1].LookupChild(name)
	if err != nil {
		return nil, nil, nil, err
	}
	directory, leaf := child.GetPair()
	if directory != nil {
		return directory, nil, nil, nil
	}
	var attributes virtual.Attributes
	leaf.VirtualGetAttributes(cw.context, virtual.AttributesMaskSymlinkTarget, &attributes)
	target, _ := attributes.GetSymlinkTarget()
	return nil, leaf, target, nil
}

func (cw *finalizedTargetWalker) OnDirectory(name path.Component) (path.GotDirectoryOrSymlink, error) {
	directory, _, target, err := cw.lookup(name)
	if err != nil {
		return nil, err
	}
	if directory != nil {
		cw.directories = append(cw.directories, directory)
		cw.components = append(cw.components, name)
		return path.GotDirectory{Child: cw, IsReversible: true}, nil
	}
	if target == nil {
		return nil, syscall.ENOTDIR
	}
	return path.GotSymlink{Parent: cw, Target: target}, nil
}

func (cw *finalizedTargetWalker) OnTerminal(name path.Component) (*path.GotSymlink, error) {
	directory, leaf, target, err := cw.lookup(name)
	if err != nil {
		return nil, err
	}
	if directory != nil {
		cw.isDirectory = true
		return nil, nil
	}
	if target != nil {
		return &path.GotSymlink{Parent: cw, Target: target}, nil
	}
	cw.components = append(cw.components, name)
	cw.leaf = leaf
	return nil, nil
}

func (cw *finalizedTargetWalker) OnUp() (path.ComponentWalker, error) {
	if len(cw.directories) == 1 {
		// Leaving the output path.
		return path.VoidComponentWalker, nil
	}
	cw.directories = cw.directories[:len(cw.directories)-1]
	cw.components = cw.components[:len(cw.components)-1]
	return cw, nil
}

// lookupFinalizedPath resolves the path of a finalized file or tree
// artifact relative to the output path. It returns the directories
// along the path and the path's components, and the file or directory
// at the path, or false if nothing is present at the path.
func lookupFinalizedPath(root virtual.PrepopulatedDirectory, p string) ([]virtual.PrepopulatedDirectory, []path.Component, virtual.LinkableLeaf, virtual.PrepopulatedDirectory, bool) {
	var components []path.Component
	for _, name := range strings.Split(p, "/") {
		component, ok := path.NewComponent(name)
		if !ok {
			return nil, nil, nil, nil, false
		}
		components = append(components, component)
	}
	directories := []virtual.PrepopulatedDirectory{root}
	for i, component := range components {
		child, err := directories[len(directories)-1].LookupChild(component)
		if err != nil {
			return nil, nil, nil, nil, false
		}
		directory, leaf := child.GetPair()
		if i == len(components)-1 {
			return directories, components, leaf, directory, true
		}
		if directory == nil {
			return nil, nil, nil, nil, false
		}
		directories = append(directories, directory)
	}
	return nil, nil, nil, nil, false
}

// FinalizeBuild can be called by a build client to indicate the current
// build has completed. This prevents successive StageArtifacts() and
// BatchStat() calls from being processed.
func (d *BazelOutputServiceDirectory) FinalizeBuild(ctx context.Context, request *bazeloutputservice.FinalizeBuildRequest) (*bazeloutputservice.FinalizeBuildResponse, error) {
	// Look up the output base ID associated with the build ID,
	// so that we may mark that output base ID busy.
	d.lock.Lock()
	outputPathState, ok := d.buildIDs[request.BuildId]
	d.lock.Unlock()
	if !ok {
		return &bazeloutputservice.FinalizeBuildResponse{}, nil
	}

	release, err := d.acquireOutputBase(ctx, outputPathState.outputBaseID)
	if err != nil {
		return nil, err
	}
	defer release()

	// Silently ignore requests for unknown build IDs. This ensures
	// that FinalizeBuild() remains idempotent.
	d.lock.Lock()
	if outputPathState, ok := d.buildIDs[request.BuildId]; ok {
		buildState := outputPathState.buildState
		delete(d.buildIDs, buildState.id)
		outputPathState.buildState = nil
		d.lock.Unlock()
		// Any change made after the tracker stops tracking the
		// build counts against the next build.
		var accounted bool
		var changeCount uint64
		if tracker := outputPathState.rootDirectory.GetChangeTracker(); tracker != nil {
			accounted, changeCount = tracker.FinishBuild(buildState.trackerGeneration, request.BuildSuccessful)
		}
		outputPathState.rootDirectory.FinalizeBuild(ctx, buildState.digestFunction)
		if accounted {
			d.lock.Lock()
			outputPathState.lastFinalizedBuildID = buildState.id
			outputPathState.changeCountAtFinalize = changeCount
			d.lock.Unlock()
		}
	} else {
		d.lock.Unlock()
	}
	return &bazeloutputservice.FinalizeBuildResponse{}, nil
}

// VirtualGetAttributes returns the attributes of the root directory of
// the Bazel Output Service.
func (d *BazelOutputServiceDirectory) VirtualGetAttributes(ctx context.Context, requested virtual.AttributesMask, attributes *virtual.Attributes) {
	attributes.SetFileType(filesystem.FileTypeDirectory)
	attributes.SetHasNamedAttributes(false)
	attributes.SetIsInNamedAttributeDirectory(false)
	attributes.SetPermissions(virtual.PermissionsRead | virtual.PermissionsExecute)
	attributes.SetSizeBytes(0)
	if requested&(virtual.AttributesMaskChangeID|virtual.AttributesMaskLinkCount) != 0 {
		d.lock.Lock()
		attributes.SetChangeID(d.changeID)
		attributes.SetLinkCount(virtual.EmptyDirectoryLinkCount + uint32(len(d.outputBaseIDs)))
		d.lock.Unlock()
	}
	d.handle.GetAttributes(requested, attributes)
}

// VirtualLookup can be used to look up the root directory of an output
// path for a given output base.
func (d *BazelOutputServiceDirectory) VirtualLookup(ctx context.Context, name path.Component, requested virtual.AttributesMask, out *virtual.Attributes) (virtual.DirectoryChild, virtual.Status) {
	d.lock.Lock()
	outputPathState, ok := d.outputBaseIDs[name]
	d.lock.Unlock()
	if !ok {
		return virtual.DirectoryChild{}, virtual.StatusErrNoEnt
	}
	outputPathState.rootDirectory.VirtualGetAttributes(ctx, requested, out)
	return virtual.DirectoryChild{}.FromDirectory(outputPathState.rootDirectory), virtual.StatusOK
}

// VirtualOpenChild can be used to open or create a file in the root
// directory of the Bazel Output Service. Because this directory never
// contains any files, this function is guaranteed to fail.
func (d *BazelOutputServiceDirectory) VirtualOpenChild(ctx context.Context, name path.Component, shareAccess virtual.ShareMask, createAttributes *virtual.Attributes, existingOptions *virtual.OpenExistingOptions, requested virtual.AttributesMask, openedFileAttributes *virtual.Attributes) (virtual.Leaf, virtual.AttributesMask, virtual.ChangeInfo, virtual.Status) {
	d.lock.Lock()
	_, ok := d.outputBaseIDs[name]
	d.lock.Unlock()
	if ok {
		return virtual.ReadOnlyDirectoryOpenChildWrongFileType(existingOptions, virtual.StatusErrIsDir)
	}
	return virtual.ReadOnlyDirectoryOpenChildDoesntExist(createAttributes)
}

// VirtualReadDir returns a list of all the output paths managed by this
// Bazel Output Service.
func (d *BazelOutputServiceDirectory) VirtualReadDir(ctx context.Context, firstCookie uint64, requested virtual.AttributesMask, reporter virtual.DirectoryEntryReporter) virtual.Status {
	d.lock.Lock()
	defer d.lock.Unlock()

	// Find the first output path past the provided cookie.
	outputPathState := d.outputPaths.next
	for {
		if outputPathState == &d.outputPaths {
			return virtual.StatusOK
		}
		if outputPathState.cookie >= firstCookie {
			break
		}
		outputPathState = outputPathState.next
	}

	// Return information for the remaining output paths.
	for ; outputPathState != &d.outputPaths; outputPathState = outputPathState.next {
		child := outputPathState.rootDirectory
		var attributes virtual.Attributes
		child.VirtualGetAttributes(ctx, requested, &attributes)
		if !reporter.ReportEntry(outputPathState.cookie+1, outputPathState.outputBaseID, virtual.DirectoryChild{}.FromDirectory(child), &attributes) {
			break
		}
	}
	return virtual.StatusOK
}

// VirtualApply can be used to apply any custom operations against the
// directory object. For this directory type, no custom operations are
// defined.
func (*BazelOutputServiceDirectory) VirtualApply(data any) bool {
	return false
}
