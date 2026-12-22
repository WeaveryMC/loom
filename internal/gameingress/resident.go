package gameingress

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/WeaveryMC/loom/internal/ingress"
	"github.com/WeaveryMC/loom/internal/placementpublish"
	"github.com/WeaveryMC/loom/internal/transport"
)

// ResidentSequenceFileName is the persistent last-accepted sequence state file
// inside --placement-state-dir. It is written 0600 with an atomic rename.
const (
	ResidentSequenceFileName    = "resident-last-sequence.json"
	ResidentInitializedFileName = "resident-state-initialized"
)

type residentSequenceFile struct {
	PeerID       string `json:"peer_id"`
	LastSequence uint64 `json:"last_sequence"`
}

// residentPlacement is the ingress-side receiver for authenticated resident
// placement snapshots. It caches only the latest valid signed snapshot from the
// allowlisted resident peer and enforces a persistent monotonic sequence.
type residentPlacement struct {
	peerID           string
	keys             map[string]ed25519.PublicKey
	requireSignature bool
	stateDir         string
	statePath        string
	logger           *log.Logger
	now              func() time.Time

	mu              sync.Mutex
	nextStreamID    uint64
	currentStreamID uint64
	active          bool
	lastSequence    uint64
	snapshot        placementpublish.Snapshot
	hasSnapshot     bool
}

func newResidentPlacement(peerID string, keys map[string]ed25519.PublicKey, requireSignature bool, stateDir string, logger *log.Logger) (*residentPlacement, error) {
	if strings.TrimSpace(peerID) == "" {
		return nil, errors.New("resident peer id is required")
	}
	if requireSignature && len(keys) == 0 {
		return nil, errors.New("resident signature verification requires at least one key")
	}
	if strings.TrimSpace(stateDir) == "" {
		return nil, errors.New("placement state dir is required")
	}
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		return nil, fmt.Errorf("create placement state dir: %w", err)
	}
	if logger == nil {
		logger = log.Default()
	}
	statePath := filepath.Join(stateDir, ResidentSequenceFileName)
	markerPath := filepath.Join(stateDir, ResidentInitializedFileName)
	_, stateErr := os.Stat(statePath)
	stateExists := stateErr == nil
	if stateErr != nil && !errors.Is(stateErr, os.ErrNotExist) {
		return nil, fmt.Errorf("stat placement sequence state: %w", stateErr)
	}
	_, markerErr := os.Stat(markerPath)
	markerExists := markerErr == nil
	if markerErr != nil && !errors.Is(markerErr, os.ErrNotExist) {
		return nil, fmt.Errorf("stat placement state marker: %w", markerErr)
	}
	var lastSequence uint64
	if !stateExists {
		if markerExists {
			return nil, errors.New("placement sequence state missing after initialization")
		}
		initialState, err := json.Marshal(residentSequenceFile{PeerID: peerID, LastSequence: 0})
		if err != nil {
			return nil, fmt.Errorf("encode initial placement state: %w", err)
		}
		if err := atomicWriteFile0600(statePath, initialState); err != nil {
			return nil, fmt.Errorf("initialize placement sequence state: %w", err)
		}
		if err := atomicWriteFile0600(markerPath, []byte("initialized\n")); err != nil {
			return nil, fmt.Errorf("initialize placement state marker: %w", err)
		}
	} else {
		var err error
		lastSequence, err = loadResidentSequence(statePath, peerID)
		if err != nil {
			return nil, err
		}
		if !markerExists {
			if err := atomicWriteFile0600(markerPath, []byte("initialized\n")); err != nil {
				return nil, fmt.Errorf("write placement state marker: %w", err)
			}
		}
	}
	return &residentPlacement{
		peerID:           peerID,
		keys:             keys,
		requireSignature: requireSignature,
		stateDir:         stateDir,
		statePath:        statePath,
		logger:           logger,
		now:              time.Now,
		lastSequence:     lastSequence,
	}, nil
}

func loadResidentSequence(path, peerID string) (uint64, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read placement sequence state: %w", err)
	}
	var state residentSequenceFile
	if err := json.Unmarshal(raw, &state); err != nil {
		return 0, fmt.Errorf("decode placement sequence state: %w", err)
	}
	if state.PeerID != peerID {
		return 0, fmt.Errorf("placement sequence state peer_id %q does not match configured resident peer", state.PeerID)
	}
	return state.LastSequence, nil
}

func (resident *residentPlacement) logf(format string, arguments ...any) {
	resident.logger.Printf(format, arguments...)
}

// persistSequenceLocked writes the new sequence before the snapshot becomes
// routable. The caller holds resident.mu.
func (resident *residentPlacement) persistSequenceLocked(sequence uint64) error {
	encoded, err := json.Marshal(residentSequenceFile{PeerID: resident.peerID, LastSequence: sequence})
	if err != nil {
		return err
	}
	return atomicWriteFile0600(resident.statePath, encoded)
}

func atomicWriteFile0600(path string, data []byte) error {
	temporary := path + ".tmp"
	_ = os.Remove(temporary)
	file, err := os.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		_ = os.Remove(temporary)
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		_ = os.Remove(temporary)
		return err
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(temporary)
		return err
	}
	if err := os.Rename(temporary, path); err != nil {
		_ = os.Remove(temporary)
		return err
	}
	if directory, err := os.Open(filepath.Dir(path)); err == nil {
		_ = directory.Sync()
		_ = directory.Close()
	}
	return nil
}

func (resident *residentPlacement) handleStream(stream transport.Stream) {
	defer func() { _ = stream.Close() }()
	peerStream, ok := stream.(transport.PeerStream)
	if !ok {
		resident.logf("LOOM_GAME_INGRESS event=resident_rejected reason=unauthenticated_stream")
		return
	}
	remotePeer := peerStream.RemotePeerID()
	if remotePeer != resident.peerID {
		resident.logf("LOOM_GAME_INGRESS event=resident_rejected reason=unknown_resident_peer peer_id=%s", remotePeer)
		return
	}
	streamID := resident.beginStream()
	defer resident.endStream(streamID)
	reader := bufio.NewReaderSize(stream, 4096)
	for {
		snapshot, err := placementpublish.ReadSnapshot(reader)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				resident.logf("LOOM_GAME_INGRESS event=resident_stream_closed peer_id=%s reason=snapshot_read_error", remotePeer)
			}
			return
		}
		if err := resident.acceptSnapshot(streamID, snapshot); err != nil {
			resident.logf("LOOM_GAME_INGRESS event=resident_rejected peer_id=%s reason=%q", remotePeer, err.Error())
			return
		}
	}
}

func (resident *residentPlacement) beginStream() uint64 {
	resident.mu.Lock()
	defer resident.mu.Unlock()
	resident.nextStreamID++
	streamID := resident.nextStreamID
	resident.currentStreamID = streamID
	resident.active = true
	// A new stream must prove freshness again before any route is eligible.
	resident.hasSnapshot = false
	resident.snapshot = placementpublish.Snapshot{}
	resident.logf("LOOM_GAME_INGRESS event=resident_stream peer_id=%s stream=%d", resident.peerID, streamID)
	return streamID
}

func (resident *residentPlacement) endStream(streamID uint64) {
	resident.mu.Lock()
	if resident.currentStreamID == streamID {
		resident.active = false
		resident.hasSnapshot = false
		resident.snapshot = placementpublish.Snapshot{}
		resident.mu.Unlock()
		resident.logf("LOOM_GAME_INGRESS event=resident_stream_closed peer_id=%s stream=%d reason=stream_closed", resident.peerID, streamID)
		return
	}
	resident.mu.Unlock()
}

func (resident *residentPlacement) acceptSnapshot(streamID uint64, snapshot placementpublish.Snapshot) error {
	if snapshot.ResidentPeer != resident.peerID {
		return errors.New("resident_peer mismatch")
	}
	now := resident.now()
	if err := placementpublish.Validate(snapshot, now); err != nil {
		return err
	}
	if resident.requireSignature || snapshot.KeyID != "" || snapshot.Signature != "" {
		if snapshot.KeyID == "" || snapshot.Signature == "" {
			return errors.New("resident signature required")
		}
		key, exists := resident.keys[snapshot.KeyID]
		if !exists {
			return errors.New("unknown resident signing key")
		}
		if err := placementpublish.Verify(snapshot, key); err != nil {
			return err
		}
	}
	resident.mu.Lock()
	defer resident.mu.Unlock()
	if !resident.active || resident.currentStreamID != streamID {
		return errors.New("resident stream is no longer current")
	}
	if snapshot.Sequence <= resident.lastSequence {
		return fmt.Errorf("resident sequence replay: got %d last %d", snapshot.Sequence, resident.lastSequence)
	}
	if err := resident.persistSequenceLocked(snapshot.Sequence); err != nil {
		return fmt.Errorf("persist resident sequence: %w", err)
	}
	resident.lastSequence = snapshot.Sequence
	resident.snapshot = snapshot
	resident.hasSnapshot = true
	resident.logf("LOOM_GAME_INGRESS event=resident_snapshot peer_id=%s sequence=%d revision=%s signed=%t", resident.peerID, snapshot.Sequence, snapshot.Revision, snapshot.Signature != "")
	return nil
}

// View implements PlacementSource. Only a currently active resident stream with
// a snapshot inside both its TTL and the embedded PlacementView stale bound can
// route. There is no fallback to a file or node-b metadata.
func (resident *residentPlacement) View(ctx context.Context) (ingress.PlacementView, error) {
	if err := ctx.Err(); err != nil {
		return ingress.PlacementView{}, err
	}
	resident.mu.Lock()
	active := resident.active
	hasSnapshot := resident.hasSnapshot
	snapshot := resident.snapshot
	resident.mu.Unlock()
	if !active || !hasSnapshot {
		return ingress.PlacementView{}, errors.New("resident placement snapshot unavailable")
	}
	if err := placementpublish.Validate(snapshot, resident.now()); err != nil {
		return ingress.PlacementView{}, fmt.Errorf("resident placement snapshot invalid: %w", err)
	}
	return snapshot.PlacementView, nil
}
