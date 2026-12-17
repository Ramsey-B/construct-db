//go:build darwin || linux

package records

import (
	"os"

	"golang.org/x/sys/unix"
)

func lockCatalogOwner(path string) (*os.File, error) {
	fd, err := unix.Open(path, unix.O_CREAT|unix.O_RDWR|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), path)
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() {
		f.Close()
		return nil, problem("catalog_owned", "catalog ownership lock must be a regular file")
	}
	if err = unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		f.Close()
		return nil, problem("catalog_owned", "another process owns the catalog")
	}
	return f, nil // Closing releases flock; never unlink the lock's inode.
}
