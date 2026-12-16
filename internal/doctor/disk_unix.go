//go:build !windows

package doctor

import (
	"fmt"
	"syscall"
)

// RealStatFS returns free and total bytes on the filesystem holding path.
func RealStatFS(path string) (DiskInfo, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return DiskInfo{}, fmt.Errorf("statfs %s: %w", path, err)
	}
	if st.Bsize <= 0 {
		return DiskInfo{}, fmt.Errorf("statfs %s: invalid block size %d", path, st.Bsize)
	}
	bsize := uint64(st.Bsize) //nolint:gosec // Bsize is validated positive above
	return DiskInfo{
		Total: uint64(st.Blocks) * bsize,
		Free:  uint64(st.Bavail) * bsize,
	}, nil
}
