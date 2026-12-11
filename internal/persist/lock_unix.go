//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package persist

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// LockDirectory takes a non-blocking exclusive process lock for a local store.
// It is not a distributed election or a guarantee against copied stores.
func LockDirectory(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open store lock: %w", err)
	}
	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("lock store directory (another process may be using it): %w", err)
	}
	return file, nil
}
