//go:build !(linux || darwin || freebsd || netbsd || openbsd || dragonfly)

package persist

import (
	"errors"
	"os"
)

func LockDirectory(string) (*os.File, error) {
	return nil, errors.New("exclusive store directory locks are unsupported on this platform")
}
