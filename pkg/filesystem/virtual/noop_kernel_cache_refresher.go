package virtual

type noopKernelCacheRefresher struct{}

// NewNoopKernelCacheRefresher creates a KernelCacheRefresher that does
// nothing. It can be used for mounts where the kernel does not cache
// directories, or where they are invalidated explicitly.
func NewNoopKernelCacheRefresher() KernelCacheRefresher {
	return noopKernelCacheRefresher{}
}

func (noopKernelCacheRefresher) RefreshDirectory(directoryPath string) {}
