//go:build !(linux || darwin || freebsd || netbsd || openbsd || dragonfly)

package authority

import (
	"os"

	"github.com/WeaveryMC/loom/internal/persist"
)

func lockStore(path string) (*os.File, error) {
	return persist.LockDirectory(path)
}
