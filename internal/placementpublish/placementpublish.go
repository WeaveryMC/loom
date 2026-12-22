// Package placementpublish defines the resident coordinator read-only placement snapshot
// stream consumed by the VPS game ingress. It is outbound-only from the resident machine:
// the resident opens an authenticated libp2p stream and sends newline-delimited snapshots.
// It never carries authority writes, lease operations, or player data.
package placementpublish

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/WeaveryMC/loom/internal/ingress"
	"github.com/WeaveryMC/loom/internal/placementview"
	"github.com/WeaveryMC/loom/internal/transport"
)

const (
	Protocol         = "/loom/ingress-placement/0.1.0"
	ProtocolVersion  = 1
	SignatureDomain  = "loom-ingress-placement-v1"
	MaxSnapshotBytes = 1 << 20
	MinTTLMillis     = 1000
	MaxTTLMillis     = 3600000
)

var (
	ErrInvalidSnapshot = errors.New("invalid placement snapshot")
	ErrSnapshotStale   = errors.New("placement snapshot is stale")
	ErrSignature       = errors.New("placement snapshot signature is invalid")
)

// Snapshot wraps the read-only PlacementView (flattened JSON fields) with resident identity,
// sequence, freshness metadata and an optional Ed25519 signature.
type Snapshot struct {
	ProtocolVersion int    `json:"protocol_version"`
	Sequence        uint64 `json:"sequence"`
	ResidentPeer    string `json:"resident_peer"`
	IssuedAtMillis  int64  `json:"issued_at_ms"`
	TTLMillis       int64  `json:"ttl_ms"`
	ingress.PlacementView
	KeyID     string `json:"key_id,omitempty"`
	Signature string `json:"signature,omitempty"`
}

// LoadSigningKey reads a base64 Ed25519 32-byte seed or 64-byte private key.
func LoadSigningKey(path string) (ed25519.PrivateKey, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read placement signing key: %w", err)
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil {
		return nil, fmt.Errorf("decode placement signing key: %w", err)
	}
	if len(decoded) == ed25519.SeedSize {
		return ed25519.NewKeyFromSeed(decoded), nil
	}
	if len(decoded) == ed25519.PrivateKeySize {
		return ed25519.PrivateKey(decoded), nil
	}
	return nil, fmt.Errorf("placement signing key must decode to 32 or 64 bytes, got %d", len(decoded))
}

// PublicKeyFromSigningKey converts a private key to its raw public key.
func PublicKeyFromSigningKey(privateKey ed25519.PrivateKey) ed25519.PublicKey {
	return privateKey.Public().(ed25519.PublicKey)
}

func jsonSHA256(value any) (string, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func canonicalSnapshot(snapshot Snapshot) ([]byte, error) {
	unitsHash, err := jsonSHA256(snapshot.Units)
	if err != nil {
		return nil, err
	}
	placementsHash, err := jsonSHA256(snapshot.Placements)
	if err != nil {
		return nil, err
	}
	return []byte(fmt.Sprintf("%s\nprotocol_version=%d\nschema_version=%d\nsequence=%d\nrevision=%s\nresident_peer=%s\nissued_at_ms=%d\nttl_ms=%d\nobserved_at_ms=%d\nstale_ms=%d\nunits_sha256=%s\nplacements_sha256=%s\n",
		SignatureDomain, snapshot.ProtocolVersion, snapshot.SchemaVersion, snapshot.Sequence, snapshot.Revision,
		snapshot.ResidentPeer, snapshot.IssuedAtMillis, snapshot.TTLMillis, snapshot.ObservedAtMillis, snapshot.StaleMillis,
		unitsHash, placementsHash)), nil
}

// Sign sets key_id and signature over the canonical snapshot fields.
func Sign(snapshot *Snapshot, privateKey ed25519.PrivateKey, keyID string) error {
	if len(privateKey) != ed25519.PrivateKeySize {
		return errors.New("placement signing key must be 64 bytes")
	}
	if keyID == "" {
		keyID = "default"
	}
	if strings.ContainsAny(keyID, " \t\r\n") {
		return errors.New("placement signing key_id must not contain whitespace")
	}
	payload, err := canonicalSnapshot(*snapshot)
	if err != nil {
		return err
	}
	snapshot.KeyID = keyID
	snapshot.Signature = hex.EncodeToString(ed25519.Sign(privateKey, payload))
	return nil
}

// Verify checks a configured signature. A snapshot without key_id/signature is rejected.
func Verify(snapshot Snapshot, publicKey ed25519.PublicKey) error {
	if len(publicKey) != ed25519.PublicKeySize {
		return errors.New("invalid placement verification key")
	}
	if snapshot.KeyID == "" || snapshot.Signature == "" {
		return fmt.Errorf("%w: missing key_id/signature", ErrSignature)
	}
	signature, err := hex.DecodeString(snapshot.Signature)
	if err != nil || len(signature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: malformed signature", ErrSignature)
	}
	payload, err := canonicalSnapshot(snapshot)
	if err != nil {
		return err
	}
	if !ed25519.Verify(publicKey, payload, signature) {
		return fmt.Errorf("%w: verification failed", ErrSignature)
	}
	return nil
}

// Validate checks envelope fields, TTL and the embedded PlacementView. Signature verification
// is separate so callers can require it with a configured trust key.
func Validate(snapshot Snapshot, now time.Time) error {
	if snapshot.ProtocolVersion != ProtocolVersion {
		return fmt.Errorf("%w: unsupported protocol_version %d", ErrInvalidSnapshot, snapshot.ProtocolVersion)
	}
	if snapshot.Sequence == 0 {
		return fmt.Errorf("%w: sequence must be positive", ErrInvalidSnapshot)
	}
	if strings.TrimSpace(snapshot.ResidentPeer) == "" {
		return fmt.Errorf("%w: resident_peer is required", ErrInvalidSnapshot)
	}
	if snapshot.IssuedAtMillis <= 0 {
		return fmt.Errorf("%w: issued_at_ms is required", ErrInvalidSnapshot)
	}
	if snapshot.TTLMillis < MinTTLMillis || snapshot.TTLMillis > MaxTTLMillis {
		return fmt.Errorf("%w: ttl_ms must be %d..%d", ErrInvalidSnapshot, MinTTLMillis, MaxTTLMillis)
	}
	issued := time.UnixMilli(snapshot.IssuedAtMillis)
	if issued.After(now.Add(5 * time.Second)) {
		return fmt.Errorf("%w: issued_at_ms is in the future", ErrInvalidSnapshot)
	}
	if now.After(issued.Add(time.Duration(snapshot.TTLMillis) * time.Millisecond)) {
		return fmt.Errorf("%w: now=%s issued=%s ttl_ms=%d", ErrSnapshotStale, now.UTC(), issued.UTC(), snapshot.TTLMillis)
	}
	if _, err := ingress.ValidatePlacementView(snapshot.PlacementView, now); err != nil {
		return err
	}
	return nil
}

// WriteSnapshot writes one newline-delimited snapshot with a hard size bound.
func WriteSnapshot(writer io.Writer, snapshot Snapshot) error {
	raw, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	if len(raw)+1 > MaxSnapshotBytes {
		return fmt.Errorf("placement snapshot exceeds %d bytes", MaxSnapshotBytes)
	}
	raw = append(raw, '\n')
	for len(raw) > 0 {
		written, err := writer.Write(raw)
		if err != nil {
			return err
		}
		if written <= 0 {
			return io.ErrShortWrite
		}
		raw = raw[written:]
	}
	return nil
}

// ReadSnapshot reads one newline-delimited snapshot. Reuse the same buffered reader for
// the next snapshot on a persistent stream.
func ReadSnapshot(reader *bufio.Reader) (Snapshot, error) {
	var line []byte
	for {
		fragment, err := reader.ReadSlice('\n')
		if len(line)+len(fragment) > MaxSnapshotBytes {
			return Snapshot{}, errors.New("placement snapshot exceeds size bound")
		}
		line = append(line, fragment...)
		if err == nil {
			break
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) {
			if len(line) == 0 {
				return Snapshot{}, io.EOF
			}
			return Snapshot{}, io.ErrUnexpectedEOF
		}
		return Snapshot{}, err
	}
	line = bytes.TrimSuffix(line, []byte{'\n'})
	line = bytes.TrimSuffix(line, []byte{'\r'})
	if len(line) == 0 {
		return Snapshot{}, errors.New("empty placement snapshot line")
	}
	var snapshot Snapshot
	if err := json.Unmarshal(line, &snapshot); err != nil {
		return Snapshot{}, fmt.Errorf("decode placement snapshot: %w", err)
	}
	return snapshot, nil
}

// Config configures the resident placement publisher.
type Config struct {
	IdentityPath    string
	IngressAddress  string
	ListenAddresses []string
	StaticRelays    []string
	MetadataPath    string
	FailoverConfig  string
	StateDir        string
	StaleMillis     int64
	Interval        time.Duration
	TTL             time.Duration
	SigningKeyPath  string
	SigningKeyID    string
	WaitForRelay    time.Duration
	HolePunching    bool
	Now             func() time.Time
	Logf            func(format string, args ...any)
}

// Run maintains the outbound placement snapshot stream until ctx ends. Metadata read/validation
// or transport failures are logged and retried; stale snapshots are never sent, so the ingress
// TTL fails closed when the resident cannot publish fresh placement.
func Run(ctx context.Context, config Config) error {
	if config.IdentityPath == "" || config.IngressAddress == "" || config.MetadataPath == "" || config.FailoverConfig == "" || config.StateDir == "" {
		return errors.New("placement publisher requires identity, ingress, metadata, failover config and state dir")
	}
	if config.Interval <= 0 {
		config.Interval = 5 * time.Second
	}
	if config.TTL <= 0 {
		config.TTL = 15 * time.Second
	}
	ttlMillis := config.TTL.Milliseconds()
	if ttlMillis < MinTTLMillis || ttlMillis > MaxTTLMillis {
		return fmt.Errorf("placement publisher ttl must be %d..%d ms", MinTTLMillis, MaxTTLMillis)
	}
	if config.Interval.Milliseconds()*2 > ttlMillis {
		return errors.New("placement publisher interval must be at most half the TTL")
	}
	if config.StaleMillis < ingress.MinStaleMillis || config.StaleMillis > ingress.MaxStaleMillis {
		return fmt.Errorf("placement publisher stale_ms must be %d..%d", ingress.MinStaleMillis, ingress.MaxStaleMillis)
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	logf := config.Logf
	if logf == nil {
		logf = log.Printf
	}
	var signingKey ed25519.PrivateKey
	if config.SigningKeyPath != "" {
		key, err := LoadSigningKey(config.SigningKeyPath)
		if err != nil {
			return err
		}
		signingKey = key
	}
	if err := os.MkdirAll(config.StateDir, 0o700); err != nil {
		return fmt.Errorf("create publisher state dir: %w", err)
	}
	sequence, err := loadSequence(filepath.Join(config.StateDir, "placement-sequence"))
	if err != nil {
		return err
	}
	socket := config.ListenAddresses
	if len(socket) == 0 {
		socket = transport.DefaultListenAddresses()
	}
	node, err := transport.NewLibp2p(ctx, transport.Config{
		IdentityPath: config.IdentityPath, ListenAddresses: socket, StaticRelays: config.StaticRelays,
		ForcePrivate: len(config.StaticRelays) > 0, EnableHolePunching: config.HolePunching,
	})
	if err != nil {
		return fmt.Errorf("start placement publisher transport: %w", err)
	}
	defer node.Close()
	if len(config.StaticRelays) > 0 && config.WaitForRelay > 0 {
		waitCtx, cancel := context.WithTimeout(ctx, config.WaitForRelay)
		address, waitErr := node.WaitForRelayAddress(waitCtx)
		cancel()
		if waitErr != nil {
			return fmt.Errorf("wait for placement publisher relay address: %w", waitErr)
		}
		logf("LOOM_PLACEMENT_PUBLISHER_RELAY node_id=%s relay_address=%s", node.NodeID(), address)
	}
	logf("LOOM_PLACEMENT_PUBLISHER_READY node_id=%s ingress=%s protocol=%s signed=%t", node.NodeID(), config.IngressAddress, Protocol, signingKey != nil)
	for {
		if ctx.Err() != nil {
			return nil
		}
		stream, err := node.OpenStream(ctx, config.IngressAddress, Protocol)
		if err != nil {
			logf("LOOM_PLACEMENT_PUBLISHER_CONNECT_ERROR node_id=%s error=%v", node.NodeID(), err)
			if !sleepContext(ctx, time.Second) {
				return nil
			}
			continue
		}
		for {
			if ctx.Err() != nil {
				_ = stream.Close()
				return nil
			}
			view, buildErr := placementview.Build(placementview.Config{
				MetadataPath: config.MetadataPath, FailoverConfigPath: config.FailoverConfig,
				StaleMillis: config.StaleMillis, Now: config.Now,
			})
			if buildErr != nil {
				logf("LOOM_PLACEMENT_PUBLISHER_BUILD_ERROR node_id=%s error=%v", node.NodeID(), buildErr)
				if !sleepContext(ctx, config.Interval) {
					_ = stream.Close()
					return nil
				}
				continue
			}
			now := config.Now().UTC()
			next := sequence + 1
			snapshot := Snapshot{ProtocolVersion: ProtocolVersion, Sequence: next, ResidentPeer: node.NodeID(),
				IssuedAtMillis: now.UnixMilli(), TTLMillis: ttlMillis, PlacementView: view}
			if err := Validate(snapshot, now); err != nil {
				logf("LOOM_PLACEMENT_PUBLISHER_VALIDATE_ERROR node_id=%s error=%v", node.NodeID(), err)
				if !sleepContext(ctx, config.Interval) {
					_ = stream.Close()
					return nil
				}
				continue
			}
			if signingKey != nil {
				if err := Sign(&snapshot, signingKey, config.SigningKeyID); err != nil {
					logf("LOOM_PLACEMENT_PUBLISHER_SIGN_ERROR node_id=%s error=%v", node.NodeID(), err)
					_ = stream.Close()
					break
				}
			}
			if err := saveSequence(filepath.Join(config.StateDir, "placement-sequence"), next); err != nil {
				logf("LOOM_PLACEMENT_PUBLISHER_SEQUENCE_ERROR node_id=%s error=%v", node.NodeID(), err)
				_ = stream.Close()
				break
			}
			sequence = next
			if err := WriteSnapshot(stream, snapshot); err != nil {
				logf("LOOM_PLACEMENT_PUBLISHER_WRITE_ERROR node_id=%s sequence=%d error=%v", node.NodeID(), sequence, err)
				_ = stream.Close()
				break
			}
			logf("LOOM_PLACEMENT_PUBLISHER_SNAPSHOT node_id=%s sequence=%d revision=%s units=%d placements=%d ttl_ms=%d signed=%t",
				node.NodeID(), sequence, snapshot.Revision, len(snapshot.Units), len(snapshot.Placements), ttlMillis, signingKey != nil)
			if !sleepContext(ctx, config.Interval) {
				_ = stream.Close()
				return nil
			}
		}
		if !sleepContext(ctx, time.Second) {
			return nil
		}
	}
}

func loadSequence(path string) (uint64, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read placement sequence: %w", err)
	}
	var value uint64
	if _, err := fmt.Sscanf(strings.TrimSpace(string(raw)), "%d", &value); err != nil {
		return 0, fmt.Errorf("parse placement sequence: %w", err)
	}
	return value, nil
}

func saveSequence(path string, value uint64) error {
	directory := filepath.Dir(path)
	temporary, err := os.CreateTemp(directory, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	name := temporary.Name()
	cleanup := func() { _ = os.Remove(name) }
	if err := temporary.Chmod(0o600); err != nil {
		_ = temporary.Close()
		cleanup()
		return err
	}
	if _, err := fmt.Fprintf(temporary, "%d\n", value); err != nil {
		_ = temporary.Close()
		cleanup()
		return err
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		cleanup()
		return err
	}
	if err := temporary.Close(); err != nil {
		cleanup()
		return err
	}
	if err := os.Rename(name, path); err != nil {
		cleanup()
		return err
	}
	if dir, err := os.Open(directory); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	return nil
}

func sleepContext(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
