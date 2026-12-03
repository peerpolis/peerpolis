//go:build !linux && !darwin && !windows

package storage

// measureDiskUsage is unsupported on platforms without a disk-free syscall binding.
func measureDiskUsage(string) (DiskUsage, error) {
	return DiskUsage{}, ErrDiskUsageUnsupported
}
