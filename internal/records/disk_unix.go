//go:build linux || darwin

package records

import (
	"fmt"
	"math"
	"os"
	"syscall"
)

func filesystemSpace(path string) (diskSample, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return diskSample{}, err
	}
	if st.Bsize <= 0 {
		return diskSample{}, fmt.Errorf("invalid filesystem block size")
	}
	block := uint64(st.Bsize)
	if block == 0 || uint64(st.Blocks) > math.MaxUint64/block || uint64(st.Bavail) > math.MaxUint64/block {
		return diskSample{}, fmt.Errorf("invalid filesystem space counters")
	}
	return diskSample{Available: uint64(st.Bavail) * block, Total: uint64(st.Blocks) * block}, nil
}

func allocatedFileBytes(info os.FileInfo) (int64, error) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st.Blocks < 0 || st.Blocks > math.MaxInt64/512 {
		return 0, fmt.Errorf("invalid allocated block count")
	}
	return st.Blocks * 512, nil
}
