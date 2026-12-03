//go:build linux || darwin

package storage

import "golang.org/x/sys/unix"

// measureDiskUsage reports filesystem usage via Statfs on Linux and macOS.
func measureDiskUsage(path string) (DiskUsage, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return DiskUsage{}, err
	}
	bsize := uint64(st.Bsize)
	total := uint64(st.Blocks) * bsize
	free := uint64(st.Bavail) * bsize
	if free > total {
		free = total
	}
	return DiskUsage{TotalBytes: total, FreeBytes: free, UsedBytes: total - free, Supported: true}, nil
}
