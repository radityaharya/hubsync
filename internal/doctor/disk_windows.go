//go:build windows

package doctor

import "errors"

// RealStatFS is not implemented on Windows.
func RealStatFS(string) (DiskInfo, error) {
	return DiskInfo{}, errors.New("disk check is not supported on Windows")
}
