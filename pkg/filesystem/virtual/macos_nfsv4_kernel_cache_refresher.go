package virtual

import (
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"

	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type macOSNFSv4KernelCacheRefresher struct {
	outputsPath string
	errorLogger util.ErrorLogger
	counter     atomic.Uint64
}

// NewMacOSNFSv4KernelCacheRefresher creates a KernelCacheRefresher that
// makes the NFSv4 client of macOS pick up changes to a directory.
//
// NFSv4 gives servers no means of invalidating directories cached by the
// client, and macOS doesn't implement CB_NOTIFY. However, when macOS
// looks up a name that it hasn't cached, it also requests the attributes
// of the parent directory. If the directory's change ID differs, it
// discards all names and listings it has cached for that directory.
func NewMacOSNFSv4KernelCacheRefresher(outputsPath string, errorLogger util.ErrorLogger) KernelCacheRefresher {
	return &macOSNFSv4KernelCacheRefresher{
		outputsPath: outputsPath,
		errorLogger: errorLogger,
	}
}

func (r *macOSNFSv4KernelCacheRefresher) RefreshDirectory(directoryPath string) {
	// Names must be unique, as macOS may cache that they don't exist.
	p := filepath.Join(r.outputsPath, directoryPath, ".bb_clientd_refresh_"+strconv.FormatUint(r.counter.Add(1), 10))
	if _, err := os.Lstat(p); err == nil {
		r.errorLogger.Log(status.Errorf(codes.Internal, "Failed to refresh kernel cache: %#v unexpectedly exists", p))
	} else if !os.IsNotExist(err) {
		r.errorLogger.Log(util.StatusWrapf(err, "Failed to refresh kernel cache using %#v", p))
	}
}
