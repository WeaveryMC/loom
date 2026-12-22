// Package unitwal is a minimal local WAL proof for W0.5. It is not wired into
// the product unit store and is not merged.
package unitwal

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"

	"github.com/WeaveryMC/loom/internal/persist"
)

const (
	walFile        = "wal.log"
	manifestFile   = "manifest.json"
	headerMagic    = "B1WAL001"
	trailerMagic   = "B1TRL001"
	formatVersion  = 1
	maxRecordBytes = 1 << 20
)

var (
	ErrCorrupt      = errors.New("unit WAL corrupt/committed data")
	ErrInvalidBatch = errors.New("invalid WAL batch")
	ErrNoCheckpoint = errors.New("checkpoint not found")
)

type Record struct {
	Seq     uint64 `json:"seq"`
	Type    string `json:"type"`
	OpID    string `json:"op_id"`
	Payload []byte `json:"payload"`
}

type Manifest struct {
	Version            int    `json:"version"`
	UnitID             string `json:"unit_id"`
	Epoch              uint64 `json:"epoch"`
	CommittedSeq       uint64 `json:"committed_seq"`
	CheckpointSeq      uint64 `json:"checkpoint_seq"`
	CheckpointChecksum string `json:"checkpoint_checksum"`
	CheckpointFile     string `json:"checkpoint_file"`
}

type WAL struct {
	mu                 sync.Mutex
	dir                string
	manifest           Manifest
	failBeforeManifest bool // test hook
}

func Open(dir, unitID string, epoch uint64) (*WAL, error) {
	if dir == "" || unitID == "" || epoch == 0 {
		return nil, ErrInvalidBatch
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	w := &WAL{dir: dir}
	path := filepath.Join(dir, manifestFile)
	if _, err := os.Stat(path); err == nil {
		if err := persist.ReadJSON(path, &w.manifest); err != nil {
			return nil, err
		}
		if w.manifest.Version != formatVersion || w.manifest.UnitID != unitID || w.manifest.Epoch != epoch {
			return nil, ErrCorrupt
		}
	} else if os.IsNotExist(err) {
		w.manifest = Manifest{Version: formatVersion, UnitID: unitID, Epoch: epoch}
		if err := persist.WriteJSON(path, w.manifest); err != nil {
			return nil, err
		}
	} else {
		return nil, err
	}
	return w, nil
}

func (w *WAL) Manifest() Manifest { w.mu.Lock(); defer w.mu.Unlock(); return w.manifest }
func (w *WAL) SetFailBeforeManifest(v bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.failBeforeManifest = v
}

func appendU32(b *bytes.Buffer, v uint32) {
	var x [4]byte
	binary.BigEndian.PutUint32(x[:], v)
	b.Write(x[:])
}
func appendU64(b *bytes.Buffer, v uint64) {
	var x [8]byte
	binary.BigEndian.PutUint64(x[:], v)
	b.Write(x[:])
}
func appendString(b *bytes.Buffer, s string) { appendU32(b, uint32(len(s))); b.WriteString(s) }
func appendBytes(b *bytes.Buffer, p []byte)  { appendU32(b, uint32(len(p))); b.Write(p) }

func encodeBatch(epoch, commitSeq uint64, records []Record) ([]byte, error) {
	if len(records) == 0 || commitSeq == 0 {
		return nil, ErrInvalidBatch
	}
	first := commitSeq - uint64(len(records)) + 1
	if first == 0 || first > commitSeq {
		return nil, ErrInvalidBatch
	}
	var payload bytes.Buffer
	for i, r := range records {
		if r.Seq != first+uint64(i) || r.Type == "" || r.OpID == "" || len(r.Payload) > maxRecordBytes {
			return nil, ErrInvalidBatch
		}
		if len(r.Payload) == 0 {
			r.Payload = []byte{}
		}
		appendU64(&payload, r.Seq)
		appendString(&payload, r.Type)
		appendString(&payload, r.OpID)
		appendBytes(&payload, r.Payload)
	}
	var b bytes.Buffer
	b.WriteString(headerMagic)
	appendU32(&b, formatVersion)
	appendU32(&b, uint32(epoch>>32))
	appendU32(&b, uint32(epoch)) // keep encoding simple/deterministic
	appendString(&b, "")         // reserved unit id placeholder? use manifest unit only; keep header simple
	appendU64(&b, first)
	appendU32(&b, uint32(len(records)))
	appendU32(&b, crc32.ChecksumIEEE(payload.Bytes()))
	b.Write(payload.Bytes())
	b.WriteString(trailerMagic)
	appendU64(&b, commitSeq)
	appendU32(&b, uint32(len(records)))
	appendU32(&b, crc32.ChecksumIEEE(b.Bytes()))
	return b.Bytes(), nil
}

func parseBatch(data []byte, offset int, unitID string, epoch uint64) ([]Record, uint64, int, error) {
	// This parser is intentionally strict; any short/corrupt batch returns an error.
	const fixedHeader = 8 + 4 + 8 + 4
	_ = fixedHeader
	r := bytes.NewReader(data[offset:])
	magic := make([]byte, 8)
	if _, err := r.Read(magic); err != nil || string(magic) != headerMagic {
		return nil, 0, offset, ErrInvalidBatch
	}
	var version, epochHi, epochLo, reservedLen uint32
	var first uint64
	var count uint32
	var payloadCRC uint32
	if err := binary.Read(r, binary.BigEndian, &version); err != nil || version != formatVersion {
		return nil, 0, offset, ErrInvalidBatch
	}
	if err := binary.Read(r, binary.BigEndian, &epochHi); err != nil {
		return nil, 0, offset, ErrInvalidBatch
	}
	if err := binary.Read(r, binary.BigEndian, &epochLo); err != nil {
		return nil, 0, offset, ErrInvalidBatch
	}
	if uint64(epochHi)<<32|uint64(epochLo) != epoch {
		return nil, 0, offset, ErrInvalidBatch
	}
	if err := binary.Read(r, binary.BigEndian, &reservedLen); err != nil || reservedLen != 0 {
		return nil, 0, offset, ErrInvalidBatch
	}
	if err := binary.Read(r, binary.BigEndian, &first); err != nil {
		return nil, 0, offset, ErrInvalidBatch
	}
	if err := binary.Read(r, binary.BigEndian, &count); err != nil || count == 0 || count > 1_000_000 {
		return nil, 0, offset, ErrInvalidBatch
	}
	if err := binary.Read(r, binary.BigEndian, &payloadCRC); err != nil {
		return nil, 0, offset, ErrInvalidBatch
	}
	payloadStart := len(data) - r.Len()
	records := make([]Record, 0, count)
	for i := uint32(0); i < count; i++ {
		var seq uint64
		var typLen, opLen, payLen uint32
		if err := binary.Read(r, binary.BigEndian, &seq); err != nil {
			return nil, 0, offset, ErrInvalidBatch
		}
		if err := binary.Read(r, binary.BigEndian, &typLen); err != nil || typLen == 0 || typLen > 4096 {
			return nil, 0, offset, ErrInvalidBatch
		}
		typ := make([]byte, typLen)
		if _, err := r.Read(typ); err != nil {
			return nil, 0, offset, ErrInvalidBatch
		}
		if err := binary.Read(r, binary.BigEndian, &opLen); err != nil || opLen == 0 || opLen > 4096 {
			return nil, 0, offset, ErrInvalidBatch
		}
		op := make([]byte, opLen)
		if _, err := r.Read(op); err != nil {
			return nil, 0, offset, ErrInvalidBatch
		}
		if err := binary.Read(r, binary.BigEndian, &payLen); err != nil || payLen > maxRecordBytes {
			return nil, 0, offset, ErrInvalidBatch
		}
		pay := make([]byte, payLen)
		if _, err := r.Read(pay); err != nil {
			return nil, 0, offset, ErrInvalidBatch
		}
		records = append(records, Record{Seq: seq, Type: string(typ), OpID: string(op), Payload: pay})
	}
	payloadEnd := len(data) - r.Len()
	if first != records[0].Seq {
		return nil, 0, offset, ErrInvalidBatch
	}
	if crc32.ChecksumIEEE(data[payloadStart:payloadEnd]) != payloadCRC {
		return nil, 0, offset, ErrInvalidBatch
	}
	trailer := make([]byte, 8)
	if _, err := r.Read(trailer); err != nil || string(trailer) != trailerMagic {
		return nil, 0, offset, ErrInvalidBatch
	}
	var commitSeq uint64
	var trailerCount, batchCRC uint32
	if err := binary.Read(r, binary.BigEndian, &commitSeq); err != nil {
		return nil, 0, offset, ErrInvalidBatch
	}
	if err := binary.Read(r, binary.BigEndian, &trailerCount); err != nil || trailerCount != count {
		return nil, 0, offset, ErrInvalidBatch
	}
	if err := binary.Read(r, binary.BigEndian, &batchCRC); err != nil {
		return nil, 0, offset, ErrInvalidBatch
	}
	end := len(data) - r.Len()
	if end < 4 || crc32.ChecksumIEEE(data[offset:end-4]) != batchCRC {
		return nil, 0, offset, ErrInvalidBatch
	}
	if commitSeq != first+uint64(count)-1 {
		return nil, 0, offset, ErrInvalidBatch
	}
	return records, commitSeq, offset + end, nil
}

func (w *WAL) AppendAndCommit(commitSeq uint64, records []Record) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if commitSeq <= w.manifest.CommittedSeq {
		return 0, ErrInvalidBatch
	}
	if uint64(len(records)) != commitSeq-w.manifest.CommittedSeq {
		return 0, ErrInvalidBatch
	}
	data, err := encodeBatch(w.manifest.Epoch, commitSeq, records)
	if err != nil {
		return 0, err
	}
	f, err := os.OpenFile(filepath.Join(w.dir, walFile), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return 0, err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return 0, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return 0, err
	}
	if err := f.Close(); err != nil {
		return 0, err
	}
	if w.failBeforeManifest {
		return 0, mistakes("manifest not advanced")
	}
	w.manifest.CommittedSeq = commitSeq
	if err := persist.WriteJSON(filepath.Join(w.dir, manifestFile), w.manifest); err != nil {
		return 0, err
	}
	return commitSeq, nil
}

func mistakes(s string) error { return fmt.Errorf("injected WAL failure: %s", s) }

func (w *WAL) Recover() ([]Record, uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	path := filepath.Join(w.dir, walFile)
	all, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, w.manifest.CommittedSeq, nil
		}
		return nil, 0, err
	}
	var replay []Record
	lastCommitted := uint64(0)
	offset := 0
	truncateAt := 0
	for offset < len(all) {
		records, commitSeq, end, err := parseBatch(all, offset, w.manifest.UnitID, w.manifest.Epoch)
		if err != nil {
			if lastCommitted < w.manifest.CommittedSeq {
				return nil, 0, ErrCorrupt
			}
			truncateAt = offset
			break
		}
		if commitSeq > w.manifest.CommittedSeq {
			truncateAt = offset
			break
		}
		if commitSeq <= lastCommitted {
			return nil, 0, ErrCorrupt
		}
		replay = append(replay, records...)
		lastCommitted = commitSeq
		offset = end
		truncateAt = end
	}
	if lastCommitted != w.manifest.CommittedSeq {
		// committed manifest claims data the valid WAL prefix does not contain
		if lastCommitted < w.manifest.CommittedSeq {
			return nil, 0, ErrCorrupt
		}
	}
	if truncateAt < len(all) {
		if err := os.Truncate(path, int64(truncateAt)); err != nil {
			return nil, 0, err
		}
	}
	return replay, lastCommitted, nil
}

func (w *WAL) WriteCheckpoint(seq uint64, data []byte) (string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if seq == 0 || seq > w.manifest.CommittedSeq {
		return "", ErrInvalidBatch
	}
	sum := sha256.Sum256(data)
	checksum := hex.EncodeToString(sum[:])
	name := fmt.Sprintf("checkpoint-%020d.bin", seq)
	if err := os.WriteFile(filepath.Join(w.dir, name), data, 0o600); err != nil {
		return "", err
	}
	f, err := os.OpenFile(filepath.Join(w.dir, name), os.O_RDWR, 0o600)
	if err != nil {
		return "", err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return "", err
	}
	_ = f.Close()
	w.manifest.CheckpointSeq = seq
	w.manifest.CheckpointChecksum = checksum
	w.manifest.CheckpointFile = name
	if err := persist.WriteJSON(filepath.Join(w.dir, manifestFile), w.manifest); err != nil {
		return "", err
	}
	return checksum, nil
}

func (w *WAL) LoadCheckpoint() (uint64, []byte, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.manifest.CheckpointFile == "" {
		return 0, nil, ErrNoCheckpoint
	}
	data, err := os.ReadFile(filepath.Join(w.dir, w.manifest.CheckpointFile))
	if err != nil {
		return 0, nil, err
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != w.manifest.CheckpointChecksum {
		return 0, nil, ErrCorrupt
	}
	return w.manifest.CheckpointSeq, data, nil
}
