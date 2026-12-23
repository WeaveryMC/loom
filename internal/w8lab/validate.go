package w8lab

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func underPrefix(path, prefix string) bool {
	path = filepath.Clean(path)
	prefix = filepath.Clean(prefix)
	return path == prefix || strings.HasPrefix(path, prefix+string(filepath.Separator))
}

// validateLabRoot enforces the lab-only allowlist and rejects home/root/NAS/production
// paths and symlinks escaping the allowlist.
func validateLabRoot(root string) (string, error) {
	if root == "" || strings.ContainsAny(root, "\x00\r\n") {
		return "", errors.New("lab root is required and must not contain control characters")
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	clean := filepath.Clean(abs)
	if clean == string(filepath.Separator) || clean == "/home" || clean == "/home/wuyi" {
		return "", fmt.Errorf("lab root %q is not an allowlisted lab path", clean)
	}
	// Explicit allowlist: only the W8 lab root and the OS temp directory (tests/local lab).
	allowed := []string{"/home/wuyi/b1-w8-lab", filepath.Clean(os.TempDir())}
	if !underPrefix(clean, allowed[0]) && !underPrefix(clean, allowed[1]) {
		return "", fmt.Errorf("lab root %q is outside the allowlisted lab prefixes", clean)
	}
	// Reject known production/NAS/evidence paths even if they share a prefix.
	for _, bad := range []string{"/home/wuyi/nas-chishi", "/home/wuyi/b1-w8-evidence", "/home/wuyi/b1-w8-acceptance"} {
		if underPrefix(clean, bad) {
			return "", fmt.Errorf("lab root %q is a protected path", clean)
		}
	}
	// Reject symlink escape at any existing component.
	check := clean
	for {
		if resolved, err := filepath.EvalSymlinks(check); err == nil {
			if !underPrefix(resolved, allowed[0]) && !underPrefix(resolved, allowed[1]) {
				return "", fmt.Errorf("lab root symlink escapes allowlist: %s -> %s", clean, resolved)
			}
			for _, bad := range []string{"/home/wuyi/nas-chishi", "/home/wuyi/b1-w8-evidence", "/home/wuyi/b1-w8-acceptance"} {
				if underPrefix(resolved, bad) {
					return "", fmt.Errorf("lab root symlink target %q is protected", resolved)
				}
			}
			break
		}
		parent := filepath.Dir(check)
		if parent == check {
			break
		}
		check = parent
	}
	return clean, nil
}

func validLabToken(id string, max int) bool {
	if id == "" || len(id) > max || id == "." || id == ".." || strings.Contains(id, "..") {
		return false
	}
	for i, c := range id {
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-' {
			continue
		}
		if i == 0 {
			return false
		}
		return false
	}
	return !(id[0] == '.' || id[0] == '-') && filepath.Base(id) == id && !strings.ContainsAny(id, "/\\")
}

func validateRunID(id string) error {
	if !validLabToken(id, 128) {
		return fmt.Errorf("invalid run id %q: must be a single safe path component", id)
	}
	return nil
}

func validateWorldID(id string) error {
	if id == "" || len(id) > 256 || strings.ContainsAny(id, "\x00\r\n\\/") || strings.Contains(id, "..") {
		return fmt.Errorf("invalid world id %q", id)
	}
	return nil
}

func validateBinary(name, path string) (string, error) {
	if path == "" || strings.ContainsAny(path, "\x00\r\n") {
		return "", fmt.Errorf("invalid %s binary path", name)
	}
	resolved, err := exec.LookPath(path)
	if err != nil {
		return "", fmt.Errorf("%s binary %q unavailable: %w", name, path, err)
	}
	abs, err := filepath.Abs(resolved)
	if err != nil {
		return "", err
	}
	eval, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", err
	}
	allowed := []string{filepath.Clean(os.TempDir()), "/home/wuyi/b1-w8-lab", "/home/wuyi/b1-w8-evidence"}
	ok := false
	for _, prefix := range allowed {
		if underPrefix(eval, prefix) {
			ok = true
			break
		}
	}
	if !ok {
		return "", fmt.Errorf("%s binary %q is outside the lab/evidence/workspace allowlist", name, eval)
	}
	info, err := os.Stat(eval)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
		return "", fmt.Errorf("%s binary %q is not a regular executable", name, eval)
	}
	return eval, nil
}

func validatePRAStatusFile(path string) (string, error) {
	if path == "" {
		return "", nil
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	clean := filepath.Clean(abs)
	allowed := []string{filepath.Clean(os.TempDir()), "/home/wuyi/b1-w8-lab", "/home/wuyi/b1-w8-evidence"}
	ok := false
	for _, prefix := range allowed {
		if underPrefix(clean, prefix) {
			ok = true
			break
		}
	}
	if !ok {
		return "", fmt.Errorf("PR A status path %q is outside the lab/evidence allowlist", clean)
	}
	eval, err := filepath.EvalSymlinks(clean)
	if err != nil {
		return "", err
	}
	ok = false
	for _, prefix := range allowed {
		if underPrefix(eval, prefix) {
			ok = true
			break
		}
	}
	if !ok {
		return "", fmt.Errorf("PR A status symlink escapes allowlist: %s -> %s", clean, eval)
	}
	info, err := os.Stat(eval)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("PR A status path %q is not a regular file", eval)
	}
	return clean, nil
}
