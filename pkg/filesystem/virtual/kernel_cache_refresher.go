package virtual

// KernelCacheRefresher is used by BazelOutputServiceDirectory to make
// the kernel pick up changes to directories that were not made through
// the mount.
type KernelCacheRefresher interface {
	// RefreshDirectory is called after the contents of a directory
	// have changed, and before the change is reported to the client.
	// Paths are relative to the root of the
	// BazelOutputServiceDirectory. No locks are held.
	RefreshDirectory(directoryPath string)
}
