//go:build windows

package storage

import "golang.org/x/sys/windows"

// measureDiskUsage reports filesystem usage via GetDiskFreeSpaceEx on Windows.
func measureDiskUsage(path string) (DiskUsage, error) {
	ptr, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return DiskUsage{}, err
	}
	var freeAvail, total, totalFree uint64
	if err := windows.GetDiskFreeSpaceEx(ptr, &freeAvail, &total, &totalFree); err != nil {
		return DiskUsage{}, err
	}
	used := uint64(0)
	if total > totalFree {
		used = total - totalFree
	}
	return DiskUsage{TotalBytes: total, FreeBytes: freeAvail, UsedBytes: used, Supported: true}, nil
}
