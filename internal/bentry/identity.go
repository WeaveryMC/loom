package bentry

import (
	"crypto/md5"
	"fmt"
	"strings"
)

type IdentityMode string

const (
	IdentityOffline IdentityMode = "offline"
	IdentityOnline  IdentityMode = "online"
)

// ValidOfflinePlayerName is the frozen offline username input rule: 1..16
// ASCII letters/digits/underscore. The username is the only client input;
// it is not an authentication secret.
func ValidOfflinePlayerName(name string) bool {
	if len(name) < 1 || len(name) > 16 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if !((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_') {
			return false
		}
	}
	return true
}

// OfflineUUID returns the canonical Java UUID.nameUUIDFromBytes("OfflinePlayer:"
// + name) profile UUID: MD5 input, UUID version 3 bits and RFC 4122 variant,
// lowercase canonical form. This is the offline identity rule frozen in r4.
func OfflineUUID(name string) (string, error) {
	if !ValidOfflinePlayerName(name) {
		return "", fmt.Errorf("%w: invalid offline player name", ErrInvalid)
	}
	sum := md5.Sum([]byte("OfflinePlayer:" + name))
	sum[6] = (sum[6] & 0x0f) | 0x30
	sum[8] = (sum[8] & 0x3f) | 0x80
	var b [36]byte
	hex := "0123456789abcdef"
	pos := 0
	for i, v := range sum {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			b[pos] = '-'
			pos++
		}
		b[pos] = hex[v>>4]
		b[pos+1] = hex[v&0x0f]
		pos += 2
	}
	return string(b[:]), nil
}

func normalizeIdentityMode(mode string) (IdentityMode, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", "offline":
		return IdentityOffline, nil
	case "online":
		return IdentityOnline, nil
	default:
		return "", fmt.Errorf("%w: identity mode must be offline (default) or online", ErrInvalid)
	}
}
