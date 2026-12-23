package bentry

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

var tokenPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

// DecodeStrictJSON decodes exactly one JSON value into dst, rejecting unknown
// fields, duplicate keys (at every object depth), malformed UTF-8/JSON and
// trailing values. Callers enforce size limits before calling. Missing fields
// are rejected by the caller's field validation.
func DecodeStrictJSON(data []byte, dst any) error {
	if dst == nil || len(bytes.TrimSpace(data)) == 0 {
		return fmt.Errorf("%w: empty json", ErrInvalid)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := checkUniqueJSON(dec); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		if err == nil {
			return fmt.Errorf("%w: trailing json data", ErrInvalid)
		}
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	dec2 := json.NewDecoder(bytes.NewReader(data))
	dec2.DisallowUnknownFields()
	dec2.UseNumber()
	if err := dec2.Decode(dst); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	var extra any
	if err := dec2.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return fmt.Errorf("%w: trailing json value", ErrInvalid)
		}
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	return nil
}

func checkUniqueJSON(dec *json.Decoder) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := map[string]struct{}{}
		for dec.More() {
			keyTok, err := dec.Token()
			if err != nil {
				return err
			}
			key, ok := keyTok.(string)
			if !ok {
				return errors.New("object key is not a string")
			}
			if _, dup := seen[key]; dup {
				return fmt.Errorf("duplicate key %q", key)
			}
			seen[key] = struct{}{}
			if err := checkUniqueJSON(dec); err != nil {
				return err
			}
		}
		end, err := dec.Token()
		if err != nil {
			return err
		}
		if end != json.Delim('}') {
			return errors.New("unterminated object")
		}
	case '[':
		for dec.More() {
			if err := checkUniqueJSON(dec); err != nil {
				return err
			}
		}
		end, err := dec.Token()
		if err != nil {
			return err
		}
		if end != json.Delim(']') {
			return errors.New("unterminated array")
		}
	default:
		return errors.New("unexpected delimiter")
	}
	return nil
}

func decodeB64Strict(value string) ([]byte, error) {
	if value == "" {
		return nil, fmt.Errorf("%w: empty base64", ErrInvalid)
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(value)
	if err != nil {
		return nil, fmt.Errorf("%w: base64", ErrInvalid)
	}
	if base64.StdEncoding.EncodeToString(raw) != value {
		return nil, fmt.Errorf("%w: non-canonical base64", ErrInvalid)
	}
	return raw, nil
}

func validLowerHex(value string, bytesLen int) bool {
	if len(value) != bytesLen*2 {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func validHex128(value string) bool { return validLowerHex(value, 16) }
func validHex256(value string) bool { return validLowerHex(value, 32) }

func validID(value string) bool { return value != "" && tokenPattern.MatchString(value) }

func validWorld(value string) bool {
	if value == "" || len(value) > 256 || strings.ContainsAny(value, "\x00\r\n\\/*?") || strings.Contains(value, "..") {
		return false
	}
	return strings.TrimSpace(value) == value
}

func validUUID(value string) bool {
	if value == "" || value != strings.ToLower(value) {
		return false
	}
	parsed, err := uuid.Parse(value)
	return err == nil && parsed.String() == value
}

func validPeerIP(value string) bool {
	return value != "" && net.ParseIP(value) != nil && !strings.Contains(value, "%")
}

// ValidateLoopbackBackend accepts only a literal loopback host:port with a
// non-zero port; hostnames and wildcard/public addresses fail closed.
func ValidateLoopbackBackend(value string) error {
	if value == "" || value != strings.TrimSpace(value) {
		return fmt.Errorf("%w: backend must be a literal loopback host:port", ErrInvalid)
	}
	host, port, err := net.SplitHostPort(value)
	if err != nil {
		return fmt.Errorf("%w: backend must be host:port", ErrInvalid)
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("%w: backend must use a literal loopback address", ErrInvalid)
	}
	if port == "" {
		return fmt.Errorf("%w: backend port required", ErrInvalid)
	}
	for i := 0; i < len(port); i++ {
		if port[i] < '0' || port[i] > '9' {
			return fmt.Errorf("%w: backend port must be numeric 1..65535", ErrInvalid)
		}
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return fmt.Errorf("%w: backend port must be numeric 1..65535", ErrInvalid)
	}
	return nil
}

// Exported structural validators are shared by the M4 v2 header package.
func ValidControlID(value string) bool { return validID(value) }
func ValidWorldName(value string) bool { return validWorld(value) }
func ValidHex128(value string) bool    { return validHex128(value) }
func ValidSHA256Hex(value string) bool { return validHex256(value) }
