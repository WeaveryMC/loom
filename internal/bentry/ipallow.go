package bentry

import (
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
)

const (
	SchemaIPAllowlist   = "loom.entry.b.ip-allowlist/v1"
	maxIPAllowlistBytes = 1 << 20
)

type IPAllowlistScope string

const (
	IPScopeLab    IPAllowlistScope = "lab"
	IPScopePublic IPAllowlistScope = "public"
)

type ipAllowlistFile struct {
	Schema string   `json:"schema"`
	Scope  string   `json:"scope"`
	CIDRs  []string `json:"cidrs"`
}

// IPAllowlist is a default-deny, atomically reloaded source-IP allowlist. The
// public scope rejects loopback/private/link-local/documentation/test and
// multicast/unspecified ranges; those belong only in a separate lab scope.
type IPAllowlist struct {
	mu       sync.RWMutex
	path     string
	scope    IPAllowlistScope
	prefixes []netip.Prefix
	valid    bool
}

var disallowedPublicPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("127.0.0.0/8"),
	netip.MustParsePrefix("169.254.0.0/16"),
	netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("224.0.0.0/4"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("::/128"),
	netip.MustParsePrefix("::1/128"),
	netip.MustParsePrefix("::ffff:0:0/96"),
	netip.MustParsePrefix("fc00::/7"),
	netip.MustParsePrefix("fe80::/10"),
	netip.MustParsePrefix("ff00::/8"),
	netip.MustParsePrefix("2001:db8::/32"),
}

func normalizeIPScope(scope IPAllowlistScope) (IPAllowlistScope, error) {
	switch IPAllowlistScope(scope) {
	case IPScopeLab, IPScopePublic:
		return scope, nil
	default:
		return "", fmt.Errorf("%w: IP allowlist scope must be lab or public", ErrInvalid)
	}
}

func trimAllowlist(value string) string {
	start, end := 0, len(value)
	for start < end && (value[start] == ' ' || value[start] == '\t' || value[start] == '\r' || value[start] == '\n') {
		start++
	}
	for end > start && (value[end-1] == ' ' || value[end-1] == '\t' || value[end-1] == '\r' || value[end-1] == '\n') {
		end--
	}
	return value[start:end]
}

func parseAllowlistPrefix(value string) (netip.Prefix, error) {
	if value == "" || value != trimAllowlist(value) {
		return netip.Prefix{}, fmt.Errorf("%w: empty/whitespace IP allowlist entry", ErrInvalid)
	}
	for i := 0; i < len(value); i++ {
		if value[i] == '/' {
			p, err := netip.ParsePrefix(value)
			if err != nil || p.Addr().Zone() != "" || p.Addr().Is4In6() {
				return netip.Prefix{}, fmt.Errorf("%w: invalid CIDR (IPv4-mapped IPv6 must be written as IPv4)", ErrInvalid)
			}
			return p.Masked(), nil
		}
	}
	a, err := netip.ParseAddr(value)
	if err != nil || a.Zone() != "" || a.Is4In6() {
		return netip.Prefix{}, fmt.Errorf("%w: invalid IP address", ErrInvalid)
	}
	a = a.Unmap()
	return netip.PrefixFrom(a, a.BitLen()), nil
}

func buildIPAllowlist(scope IPAllowlistScope, cidrs []string) ([]netip.Prefix, error) {
	scope, err := normalizeIPScope(scope)
	if err != nil {
		return nil, err
	}
	if len(cidrs) == 0 {
		return nil, fmt.Errorf("%w: empty IP allowlist", ErrInvalid)
	}
	seen := map[netip.Prefix]struct{}{}
	prefixes := make([]netip.Prefix, 0, len(cidrs))
	for _, raw := range cidrs {
		p, err := parseAllowlistPrefix(raw)
		if err != nil {
			return nil, err
		}
		if _, dup := seen[p]; dup {
			return nil, fmt.Errorf("%w: duplicate IP allowlist entry", ErrInvalid)
		}
		seen[p] = struct{}{}
		for _, prior := range prefixes {
			if p.Overlaps(prior) {
				return nil, fmt.Errorf("%w: overlapping IP allowlist entries %s/%s", ErrInvalid, prior, p)
			}
		}
		if scope == IPScopePublic {
			for _, blocked := range disallowedPublicPrefixes {
				if p.Overlaps(blocked) {
					return nil, fmt.Errorf("%w: public scope rejects non-public range %s", ErrInvalid, p)
				}
			}
		}
		prefixes = append(prefixes, p)
	}
	return prefixes, nil
}

func NewIPAllowlist(scope IPAllowlistScope, cidrs []string) (*IPAllowlist, error) {
	prefixes, err := buildIPAllowlist(scope, cidrs)
	if err != nil {
		return nil, err
	}
	return &IPAllowlist{scope: scope, prefixes: prefixes, valid: true}, nil
}

func LoadIPAllowlistFile(path string) (*IPAllowlist, error) {
	a := &IPAllowlist{path: filepath.Clean(path)}
	if err := a.Reload(); err != nil {
		return nil, err
	}
	return a, nil
}

func readIPAllowlistSnapshot(path string) (IPAllowlistScope, []netip.Prefix, error) {
	if path == "" {
		return "", nil, fmt.Errorf("%w: IP allowlist path required", ErrInvalid)
	}
	info, err := os.Lstat(path)
	if err != nil {
		return "", nil, fmt.Errorf("IP allowlist unavailable: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return "", nil, fmt.Errorf("IP allowlist must be a regular non-symlink file")
	}
	if info.Size() <= 0 || info.Size() > maxIPAllowlistBytes {
		return "", nil, fmt.Errorf("IP allowlist size out of bounds")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", nil, fmt.Errorf("IP allowlist unreadable: %w", err)
	}
	var file ipAllowlistFile
	if err := DecodeStrictJSON(raw, &file); err != nil {
		return "", nil, fmt.Errorf("IP allowlist malformed: %w", err)
	}
	if file.Schema != SchemaIPAllowlist {
		return "", nil, fmt.Errorf("IP allowlist schema mismatch")
	}
	scope, err := normalizeIPScope(IPAllowlistScope(file.Scope))
	if err != nil {
		return "", nil, err
	}
	prefixes, err := buildIPAllowlist(scope, file.CIDRs)
	if err != nil {
		return "", nil, err
	}
	return scope, prefixes, nil
}

// Reload atomically swaps the allowlist; any failure invalidates the snapshot
// (fail closed, never old/empty/allow-all fallback).
func (a *IPAllowlist) Reload() error {
	if a == nil {
		return fmt.Errorf("%w: nil IP allowlist", ErrInvalid)
	}
	scope, prefixes, err := readIPAllowlistSnapshot(a.path)
	if err != nil {
		a.mu.Lock()
		a.valid = false
		a.prefixes = nil
		a.mu.Unlock()
		return err
	}
	a.mu.Lock()
	a.scope = scope
	a.prefixes = prefixes
	a.valid = true
	a.mu.Unlock()
	return nil
}

func (a *IPAllowlist) Scope() IPAllowlistScope {
	if a == nil {
		return ""
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	if !a.valid {
		return ""
	}
	return a.scope
}

func (a *IPAllowlist) allowedAddr(scope IPAllowlistScope, addr netip.Addr) bool {
	if a == nil || (scope != IPScopeLab && scope != IPScopePublic) || !addr.IsValid() || addr.Zone() != "" {
		return false
	}
	addr = addr.Unmap()
	a.mu.RLock()
	defer a.mu.RUnlock()
	if !a.valid || a.scope != scope || len(a.prefixes) == 0 {
		return false
	}
	for _, prefix := range a.prefixes {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func (a *IPAllowlist) AllowedAddr(scope IPAllowlistScope, addr netip.Addr) bool {
	return a.allowedAddr(scope, addr)
}

// AllowedString checks an IP literal only (no CIDR, zone, comma/list, or
// header syntax); missing/malformed/not allowed is false (fail closed).
func (a *IPAllowlist) AllowedString(scope IPAllowlistScope, value string) bool {
	if value == "" || len(value) > 64 || value != trimAllowlist(value) {
		return false
	}
	addr, err := netip.ParseAddr(value)
	if err != nil || addr.Is4In6() {
		return false
	}
	return a.allowedAddr(scope, addr)
}

func (a *IPAllowlist) AllowedIP(scope IPAllowlistScope, ip net.IP) bool {
	if ip == nil {
		return false
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return false
	}
	return a.allowedAddr(scope, addr)
}

// AllowedRemoteAddr uses only the actual TCP socket remote address, never
// headers (X-Forwarded-For/Forwarded/X-Real-IP/PROXY). Non-TCP/unknown
// addresses fail closed.
func (a *IPAllowlist) AllowedRemoteAddr(scope IPAllowlistScope, remote net.Addr) bool {
	tcp, ok := remote.(*net.TCPAddr)
	if !ok || tcp == nil {
		return false
	}
	return a.AllowedIP(scope, tcp.IP)
}
