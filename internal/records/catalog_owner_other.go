//go:build !darwin && !linux

package records

import (
	"fmt"
	"os"
)

func lockCatalogOwner(string) (*os.File, error) {
	return nil, fmt.Errorf("managed catalog ownership requires Linux or macOS")
}
