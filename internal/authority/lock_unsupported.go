//go:build !linux && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly

package authority

import (
	"errors"
	"os"
)

func lockStore(string) (*os.File, error) {
	return nil, errors.New("shared Region authority requires a platform with local file locking")
}
