//go:build windows

package library

import (
	"errors"
	"os"
	"path/filepath"

	"golang.org/x/sys/windows"
)

func existingAncestor(path string) (string, error) {
	cur := filepath.Clean(path)
	for cur != "" {
		if _, err := os.Lstat(cur); err == nil {
			return cur, nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return "", os.ErrNotExist
}

func volumeSerialForPath(path string) (uint32, error) {
	target, err := existingAncestor(path)
	if err != nil {
		return 0, err
	}
	ptr, err := windows.UTF16PtrFromString(target)
	if err != nil {
		return 0, err
	}
	h, err := windows.CreateFile(
		ptr,
		0,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_FLAG_BACKUP_SEMANTICS,
		0,
	)
	if err != nil {
		return 0, err
	}
	defer func() { _ = windows.CloseHandle(h) }()
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &info); err != nil {
		return 0, err
	}
	return info.VolumeSerialNumber, nil
}

// sameDevice reports whether two paths reside on the same Windows volume.
func sameDevice(a, b string) (bool, error) {
	volA, err := volumeSerialForPath(a)
	if err != nil {
		return false, err
	}
	volB, err := volumeSerialForPath(b)
	if err != nil {
		return false, err
	}
	return volA == volB, nil
}

// freeBytes returns caller-available free bytes on the volume hosting path.
func freeBytes(path string) uint64 {
	target, err := existingAncestor(path)
	if err != nil {
		return 0
	}
	ptr, err := windows.UTF16PtrFromString(target)
	if err != nil {
		return 0
	}
	var freeAvailable, totalBytes, totalFree uint64
	if err := windows.GetDiskFreeSpaceEx(ptr, &freeAvailable, &totalBytes, &totalFree); err != nil {
		return 0
	}
	return freeAvailable
}
