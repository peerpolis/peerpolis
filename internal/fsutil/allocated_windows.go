//go:build windows

package fsutil

import "os"

// allocatedBytes falls back to the apparent size on Windows: os.FileInfo does not
// expose allocated block counts, and adding a Windows API call for a sparse-file
// accounting detail is not justified by this milestone. The fallback is
// conservative (it can over-count a sparse spill file, never under-count).
func allocatedBytes(info os.FileInfo) uint64 {
	return apparentBytes(info)
}
