//go:build !windows

package fsutil

import (
	"os"
	"syscall"
)

// allocatedBytes uses the POSIX stat block count (st_blocks is always 512-byte
// units) so sparse files report what they actually occupy.
func allocatedBytes(info os.FileInfo) uint64 {
	if info == nil || info.IsDir() {
		return 0
	}
	if st, ok := info.Sys().(*syscall.Stat_t); ok && st.Blocks > 0 {
		return uint64(st.Blocks) * 512
	}
	return apparentBytes(info)
}
