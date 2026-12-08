//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package authority

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

func lockStore(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open Region authority lock: %w", err)
	}
	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("lock Region authority store (another primary may be running): %w", err)
	}
	return file, nil
}
