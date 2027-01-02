package virtual

import (
	"context"

	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/pool"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/util"
)

type inMemoryOutputPathFactory struct {
	filePool              pool.FilePool
	symlinkFactory        virtual.SymlinkFactory
	handleAllocator       virtual.StatefulHandleAllocator
	initialContentsSorter virtual.Sorter
	clock                 clock.Clock
}

// NewInMemoryOutputPathFactory creates an OutputPathFactory that simply
// creates output paths that store all of their data in memory.
func NewInMemoryOutputPathFactory(filePool pool.FilePool, symlinkFactory virtual.SymlinkFactory, handleAllocator virtual.StatefulHandleAllocator, initialContentsSorter virtual.Sorter, clock clock.Clock) OutputPathFactory {
	return &inMemoryOutputPathFactory{
		filePool:              filePool,
		symlinkFactory:        symlinkFactory,
		handleAllocator:       handleAllocator,
		initialContentsSorter: initialContentsSorter,
		clock:                 clock,
	}
}

func (opf *inMemoryOutputPathFactory) StartInitialBuild(outputBaseID path.Component, casFileFactory virtual.CASFileFactory, digestFunction digest.Function, errorLogger util.ErrorLogger) OutputPath {
	tracker := NewOutputPathChangeTracker()
	filePool := tracker.NewFilePool(opf.filePool)
	defaultAttributesSetter := func(requested virtual.AttributesMask, attributes *virtual.Attributes) {}
	namedAttributesFactory := virtual.NewInMemoryNamedAttributesFactory(
		virtual.NewHandleAllocatingFileAllocator(
			virtual.NewPoolBackedFileAllocator(
				filePool,
				errorLogger,
				defaultAttributesSetter,
				virtual.InNamedAttributeDirectoryNamedAttributesFactory,
			),
			opf.handleAllocator,
		),
		opf.symlinkFactory,
		errorLogger,
		opf.handleAllocator,
		opf.clock,
	)
	directory := virtual.NewInMemoryPrepopulatedDirectory(
		virtual.NewHandleAllocatingFileAllocator(
			virtual.NewPoolBackedFileAllocator(
				filePool,
				errorLogger,
				defaultAttributesSetter,
				namedAttributesFactory,
			),
			opf.handleAllocator,
		),
		opf.symlinkFactory,
		errorLogger,
		opf.handleAllocator,
		opf.initialContentsSorter,
		/* hiddenFilesMatcher = */ func(string) bool { return false },
		opf.clock,
		virtual.CaseSensitiveComponentNormalizer,
		defaultAttributesSetter,
		namedAttributesFactory,
	)
	if d, ok := directory.(virtual.ChangeObservingDirectory); ok {
		d.SetChangeObserver(tracker)
		tracker.SetRootDirectory(directory)
	} else {
		tracker = nil
	}
	return inMemoryOutputPath{
		PrepopulatedDirectory: directory,
		tracker:               tracker,
	}
}

func (opf *inMemoryOutputPathFactory) Clean(outputBaseID path.Component) error {
	// No persistent state associated with in-memory output paths.
	return nil
}

type inMemoryOutputPath struct {
	virtual.PrepopulatedDirectory
	tracker *OutputPathChangeTracker
}

func (op inMemoryOutputPath) FinalizeBuild(ctx context.Context, digestFunction digest.Function) {}

func (op inMemoryOutputPath) GetChangeTracker() *OutputPathChangeTracker {
	return op.tracker
}
