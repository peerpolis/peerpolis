//go:build windows

package library

// sameDevice is always true on Windows: staging lives under the library root, and the
// promotion path defers until readers close when rename-with-open is unsupported.
func sameDevice(_, _ string) (bool, error) { return true, nil }

// freeBytes is unavailable without platform-specific syscalls.
func freeBytes(_ string) uint64 { return 0 }
