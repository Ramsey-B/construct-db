//go:build !linux && !darwin

package records

import (
	"fmt"
	"os"
)

func filesystemSpace(string) (diskSample, error) {
	return diskSample{}, fmt.Errorf("filesystem measurements require Linux or macOS")
}
func allocatedFileBytes(os.FileInfo) (int64, error) {
	return 0, fmt.Errorf("allocated-byte measurements require Linux or macOS")
}
