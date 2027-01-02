package virtual

import (
	"context"

	re_cas "github.com/buildbarn/bb-remote-execution/pkg/cas"
	"github.com/buildbarn/bb-remote-execution/pkg/filesystem/virtual"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type localFileUploadingOutputPathFactory struct {
	OutputPathFactory
	newBlobUploader func() (re_cas.BlobUploader, func(context.Context) error)
	errorLogger     util.ErrorLogger
}

// NewLocalFileUploadingOutputPathFactory creates a decorator for
// OutputPathFactory that at the end of every build traverses the full
// output path and uploads any files into the Content Addressable
// Storage (CAS) that are not present remotely.
//
// This decorator can be used to ensure that PersistentOutputPathFactory
// is capable of persisting and restoring all files in the output path,
// even if they were at no point uploaded by Bazel.
func NewLocalFileUploadingOutputPathFactory(
	base OutputPathFactory,
	newBlobUploader func() (re_cas.BlobUploader, func(context.Context) error),
	errorLogger util.ErrorLogger,
) OutputPathFactory {
	return &localFileUploadingOutputPathFactory{
		OutputPathFactory: base,
		newBlobUploader:   newBlobUploader,
		errorLogger:       errorLogger,
	}
}

func (opf *localFileUploadingOutputPathFactory) StartInitialBuild(outputBaseID path.Component, lookupParent virtual.ParentLookupFunc, casFileFactory virtual.CASFileFactory, digestFunction digest.Function, errorLogger util.ErrorLogger) OutputPath {
	return &localFileUploadingOutputPath{
		OutputPath:   opf.OutputPathFactory.StartInitialBuild(outputBaseID, lookupParent, casFileFactory, digestFunction, errorLogger),
		factory:      opf,
		outputBaseID: outputBaseID,
	}
}

type localFileUploadingOutputPath struct {
	OutputPath
	factory      *localFileUploadingOutputPathFactory
	outputBaseID path.Component
}

func (op *localFileUploadingOutputPath) FinalizeBuild(ctx context.Context, digestFunction digest.Function) {
	op.OutputPath.FinalizeBuild(ctx, digestFunction)

	// Other output bases may be finalized concurrently. Flush only
	// this build's files with this RPC's credentials and deadline.
	blobUploader, flush := op.factory.newBlobUploader()

	// Bazel has already finished building. Don't wait for unrelated
	// processes that still have files open for writing.
	writableFileUploadDelay := make(chan struct{})
	close(writableFileUploadDelay)
	uploader := localFileUploader{
		context:                 ctx,
		blobUploader:            blobUploader,
		digestFunction:          digestFunction,
		outputBaseID:            op.outputBaseID,
		writableFileUploadDelay: writableFileUploadDelay,
	}
	err1 := uploader.uploadLocalFilesRecursive(op.OutputPath, nil)
	err2 := flush(ctx)
	if err1 != nil {
		op.factory.errorLogger.Log(err1)
	} else if err2 != nil {
		op.factory.errorLogger.Log(util.StatusWrapf(err2, "Failed to upload the contents of output path %#v", op.outputBaseID.String()))
	}
}

type localFileUploader struct {
	context                 context.Context
	blobUploader            re_cas.BlobUploader
	digestFunction          digest.Function
	outputBaseID            path.Component
	writableFileUploadDelay <-chan struct{}
}

func (u *localFileUploader) uploadLocalFilesRecursive(d virtual.PrepopulatedDirectory, dPath *path.Trace) error {
	directories, leaves, err := d.LookupAllChildren()
	if err != nil {
		return util.StatusWrapf(err, "Failed to look up children of directory %#v in output path %#v", dPath.GetUNIXString(), u.outputBaseID.String())
	}
	for _, entry := range directories {
		err := u.uploadLocalFilesRecursive(entry.Child, dPath.Append(entry.Name))
		if err != nil {
			return err
		}
	}
	for _, entry := range leaves {
		p := virtual.ApplyUploadFile{
			Context:                 u.context,
			BlobUploader:            u.blobUploader,
			DigestFunction:          u.digestFunction,
			WritableFileUploadDelay: u.writableFileUploadDelay,
		}
		if !entry.Child.VirtualApply(&p) {
			panic("output path contains leaves that don't support ApplyUploadFile")
		}
		if p.Err != nil && status.Code(p.Err) != codes.InvalidArgument {
			return util.StatusWrapf(p.Err, "Failed to upload local file %#v in output path %#v", dPath.Append(entry.Name).GetUNIXString(), u.outputBaseID.String())
		}
	}
	return nil
}
