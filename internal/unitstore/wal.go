// Package unitstore is the W3 per-unit local file store: manifest, WAL
// batches with commit trailers, group commit/fsync/ack, checkpoint and
// recovery. It has no central bbolt/authority dependency; unit data lives in
// per-unit directories owned by the node currently allowed to write them.
package unitstore

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"path/filepath"
	"strings"
	"time"
)

const (
	FormatVersion   = 1
	MaxRecordBytes  = 1 << 20
	MaxFieldBytes   = 4096
	MaxGroupDefault = 64
	MaxBatchRecords = 100000
	MaxBatchBytes   = 64 << 20
	MaxGroupBytes   = 64 << 20

	walMagic        = "LOOMUWAL"
	trailerMagic    = "LOOMTRL1"
	checkpointMagic = "LOOMCKPT"
)

var (
	ErrInvalid          = errors.New("invalid unit store request")
	ErrCorrupt          = errors.New("unit store corrupt/committed data")
	ErrEpochMismatch    = errors.New("unit store ownership epoch mismatch")
	ErrIdentityMismatch = errors.New("unit store unit/world identity mismatch")
	ErrLocked           = errors.New("unit store directory is locked")
	ErrClosed           = errors.New("unit store is closed")
	ErrFailed           = errors.New("unit store failed closed")
)

type Identity struct {
	UnitID         string `json:"unit_id"`
	World          string `json:"world"`
	OwnershipEpoch uint64 `json:"ownership_epoch"`
}

type Region struct {
	X int `json:"x"`
	Z int `json:"z"`
}

type Record struct {
	Seq         uint64 `json:"seq"`
	Region      Region `json:"region"`
	Cell        string `json:"cell,omitempty"`
	OpID        string `json:"op_id"`
	Type        string `json:"type"`
	Payload     []byte `json:"payload"`
	PayloadHash string `json:"payload_hash"`
}

type Manifest struct {
	FormatVersion      int    `json:"format_version"`
	UnitID             string `json:"unit_id"`
	World              string `json:"world"`
	OwnershipEpoch     uint64 `json:"ownership_epoch"`
	CommittedSeq       uint64 `json:"committed_seq"`
	CommittedChecksum  string `json:"committed_checksum"`
	CheckpointSeq      uint64 `json:"checkpoint_seq"`
	CheckpointChecksum string `json:"checkpoint_checksum"`
	CheckpointFile     string `json:"checkpoint_file,omitempty"`
	CheckpointSize     int64  `json:"checkpoint_size,omitempty"`
}

type CommitResult struct {
	FirstSeq  uint64 `json:"first_seq"`
	CommitSeq uint64 `json:"commit_seq"`
	Count     int    `json:"count"`
	Checksum  string `json:"checksum"`
}

type CheckpointInfo struct {
	Seq      uint64 `json:"seq"`
	Checksum string `json:"checksum"`
	File     string `json:"file"`
	Size     int64  `json:"size"`
}

type Recovery struct {
	Identity           Identity `json:"identity"`
	CommittedSeq       uint64   `json:"committed_seq"`
	CommittedChecksum  string   `json:"committed_checksum"`
	CheckpointSeq      uint64   `json:"checkpoint_seq"`
	CheckpointChecksum string   `json:"checkpoint_checksum"`
	CheckpointPayload  []byte   `json:"-"`
	Records            []Record `json:"-"`
	TruncatedTailBytes int64    `json:"truncated_tail_bytes"`
}

// Hooks are deterministic test-only fault/group controls; production opens
// with nil hooks.
type Hooks struct {
	GroupWindow   time.Duration
	FailWrite     error
	FailFsync     error
	FailManifest  error
	AfterWALFsync func() error
	OnGroup       func(size int)
}

type Options struct {
	MaxGroup int
	Hooks    *Hooks
}

func (id Identity) Validate() error {
	if id.UnitID == "" || id.World == "" || id.OwnershipEpoch == 0 {
		return ErrInvalid
	}
	if len(id.UnitID) > 256 || len(id.World) > 256 || strings.ContainsAny(id.UnitID, "/\\\x00") || strings.ContainsAny(id.World, "\\\x00") {
		return ErrInvalid
	}
	return nil
}

// UnitDir returns a safe per-unit directory under root. It does not create it.
func UnitDir(root, unitID string) (string, error) {
	if root == "" || unitID == "" || unitID == "." || unitID == ".." || strings.ContainsAny(unitID, "/\\\x00") {
		return "", ErrInvalid
	}
	return filepath.Join(root, "units", unitID), nil
}

func appU32(b *bytes.Buffer, v uint32) {
	var x [4]byte
	binary.BigEndian.PutUint32(x[:], v)
	b.Write(x[:])
}
func appU64(b *bytes.Buffer, v uint64) {
	var x [8]byte
	binary.BigEndian.PutUint64(x[:], v)
	b.Write(x[:])
}
func appStr(b *bytes.Buffer, s string)   { appU32(b, uint32(len(s))); b.WriteString(s) }
func appBytes(b *bytes.Buffer, p []byte) { appU32(b, uint32(len(p))); b.Write(p) }

func hashPayload(p []byte) string { sum := sha256.Sum256(p); return hex.EncodeToString(sum[:]) }

func normalizeRecord(r Record) (Record, error) {
	if r.OpID == "" || r.Type == "" || len(r.OpID) > MaxFieldBytes || len(r.Type) > MaxFieldBytes || len(r.Cell) > MaxFieldBytes {
		return Record{}, ErrInvalid
	}
	if r.Region.X < math.MinInt32 || r.Region.X > math.MaxInt32 || r.Region.Z < math.MinInt32 || r.Region.Z > math.MaxInt32 {
		return Record{}, ErrInvalid
	}
	if len(r.Payload) > MaxRecordBytes {
		return Record{}, ErrInvalid
	}
	hash := hashPayload(r.Payload)
	if r.PayloadHash != "" && !strings.EqualFold(r.PayloadHash, hash) {
		return Record{}, ErrInvalid
	}
	r.PayloadHash = hash
	r.Payload = append([]byte(nil), r.Payload...)
	return r, nil
}

func validateEncodedRecord(r Record) error {
	if r.Seq == 0 || r.OpID == "" || r.Type == "" || len(r.OpID) > MaxFieldBytes || len(r.Type) > MaxFieldBytes || len(r.Cell) > MaxFieldBytes {
		return ErrInvalid
	}
	if len(r.Payload) > MaxRecordBytes || len(r.PayloadHash) != 64 {
		return ErrInvalid
	}
	if !strings.EqualFold(r.PayloadHash, hashPayload(r.Payload)) {
		return ErrInvalid
	}
	if r.Region.X < math.MinInt32 || r.Region.X > math.MaxInt32 || r.Region.Z < math.MinInt32 || r.Region.Z > math.MaxInt32 {
		return ErrInvalid
	}
	return nil
}

// EncodeBatch frames one WAL batch: header, contiguous records, commit
// trailer and CRC. The returned checksum is the SHA-256 of the full batch.
func EncodeBatch(id Identity, records []Record) ([]byte, string, error) {
	if err := id.Validate(); err != nil {
		return nil, "", err
	}
	if len(records) == 0 || len(records) > MaxBatchRecords {
		return nil, "", ErrInvalid
	}
	first := records[0].Seq
	if first == 0 {
		return nil, "", ErrInvalid
	}
	var payloads bytes.Buffer
	var recordsBuf bytes.Buffer
	for i, r := range records {
		if r.Seq != first+uint64(i) {
			return nil, "", ErrInvalid
		}
		if err := validateEncodedRecord(r); err != nil {
			return nil, "", err
		}
		payloads.Write(r.Payload)
		rawHash, err := hex.DecodeString(r.PayloadHash)
		if err != nil || len(rawHash) != 32 {
			return nil, "", ErrInvalid
		}
		appU64(&recordsBuf, r.Seq)
		appU32(&recordsBuf, uint32(int32(r.Region.X)))
		appU32(&recordsBuf, uint32(int32(r.Region.Z)))
		appStr(&recordsBuf, r.Cell)
		appStr(&recordsBuf, r.OpID)
		appStr(&recordsBuf, r.Type)
		recordsBuf.Write(rawHash)
		appBytes(&recordsBuf, r.Payload)
	}
	var b bytes.Buffer
	b.WriteString(walMagic)
	appU32(&b, FormatVersion)
	appStr(&b, id.UnitID)
	appStr(&b, id.World)
	appU64(&b, id.OwnershipEpoch)
	appU64(&b, first)
	appU32(&b, uint32(len(records)))
	appU32(&b, crc32.ChecksumIEEE(payloads.Bytes()))
	b.Write(recordsBuf.Bytes())
	b.WriteString(trailerMagic)
	commitSeq := first + uint64(len(records)) - 1
	appU64(&b, commitSeq)
	appU32(&b, uint32(len(records)))
	appU32(&b, crc32.ChecksumIEEE(b.Bytes()))
	if b.Len() > MaxBatchBytes {
		return nil, "", ErrInvalid
	}
	raw := b.Bytes()
	sum := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sum[:]), nil
}

func rdU32(r *bytes.Reader) (uint32, error) {
	var v uint32
	err := binary.Read(r, binary.BigEndian, &v)
	return v, err
}
func rdU64(r *bytes.Reader) (uint64, error) {
	var v uint64
	err := binary.Read(r, binary.BigEndian, &v)
	return v, err
}
func rdStr(r *bytes.Reader) (string, error) {
	n, err := rdU32(r)
	if err != nil || n > MaxFieldBytes || int(n) > r.Len() {
		return "", ErrCorrupt
	}
	b := make([]byte, n)
	if _, err := r.Read(b); err != nil {
		return "", ErrCorrupt
	}
	return string(b), nil
}

// DecodeBatchAt parses one batch at offset; end is the offset after it.
func DecodeBatchAt(data []byte, offset int, expected Identity) ([]Record, CommitResult, int, error) {
	if offset < 0 || offset >= len(data) {
		return nil, CommitResult{}, offset, ErrCorrupt
	}
	r := bytes.NewReader(data[offset:])
	magic := make([]byte, 8)
	if _, err := r.Read(magic); err != nil || string(magic) != walMagic {
		return nil, CommitResult{}, offset, ErrCorrupt
	}
	version, err := rdU32(r)
	if err != nil || version != FormatVersion {
		return nil, CommitResult{}, offset, ErrCorrupt
	}
	unitID, err := rdStr(r)
	if err != nil {
		return nil, CommitResult{}, offset, ErrCorrupt
	}
	world, err := rdStr(r)
	if err != nil {
		return nil, CommitResult{}, offset, ErrCorrupt
	}
	epoch, err := rdU64(r)
	if err != nil {
		return nil, CommitResult{}, offset, ErrCorrupt
	}
	first, err := rdU64(r)
	if err != nil || first == 0 {
		return nil, CommitResult{}, offset, ErrCorrupt
	}
	count, err := rdU32(r)
	if err != nil || count == 0 || count > MaxBatchRecords {
		return nil, CommitResult{}, offset, ErrCorrupt
	}
	payloadCRC, err := rdU32(r)
	if err != nil {
		return nil, CommitResult{}, offset, ErrCorrupt
	}
	if unitID != expected.UnitID || world != expected.World {
		return nil, CommitResult{}, offset, ErrIdentityMismatch
	}
	if epoch != expected.OwnershipEpoch {
		return nil, CommitResult{}, offset, ErrEpochMismatch
	}
	records := make([]Record, 0, count)
	var payloads bytes.Buffer
	for i := uint32(0); i < count; i++ {
		seq, err := rdU64(r)
		if err != nil || seq != first+uint64(i) {
			return nil, CommitResult{}, offset, ErrCorrupt
		}
		x, err := rdU32(r)
		if err != nil {
			return nil, CommitResult{}, offset, ErrCorrupt
		}
		z, err := rdU32(r)
		if err != nil {
			return nil, CommitResult{}, offset, ErrCorrupt
		}
		cell, err := rdStr(r)
		if err != nil {
			return nil, CommitResult{}, offset, ErrCorrupt
		}
		op, err := rdStr(r)
		if err != nil || op == "" {
			return nil, CommitResult{}, offset, ErrCorrupt
		}
		typ, err := rdStr(r)
		if err != nil || typ == "" {
			return nil, CommitResult{}, offset, ErrCorrupt
		}
		hash := make([]byte, 32)
		if _, err := r.Read(hash); err != nil {
			return nil, CommitResult{}, offset, ErrCorrupt
		}
		plen, err := rdU32(r)
		if err != nil || plen > MaxRecordBytes || int(plen) > r.Len() {
			return nil, CommitResult{}, offset, ErrCorrupt
		}
		payload := make([]byte, plen)
		if _, err := r.Read(payload); err != nil {
			return nil, CommitResult{}, offset, ErrCorrupt
		}
		if hashPayload(payload) != hex.EncodeToString(hash) {
			return nil, CommitResult{}, offset, ErrCorrupt
		}
		payloads.Write(payload)
		records = append(records, Record{Seq: seq, Region: Region{X: int(int32(x)), Z: int(int32(z))}, Cell: cell, OpID: op, Type: typ, Payload: payload, PayloadHash: hex.EncodeToString(hash)})
	}
	tmagic := make([]byte, 8)
	if _, err := r.Read(tmagic); err != nil || string(tmagic) != trailerMagic {
		return nil, CommitResult{}, offset, ErrCorrupt
	}
	commitSeq, err := rdU64(r)
	if err != nil {
		return nil, CommitResult{}, offset, ErrCorrupt
	}
	tcount, err := rdU32(r)
	if err != nil || tcount != count {
		return nil, CommitResult{}, offset, ErrCorrupt
	}
	batchCRC, err := rdU32(r)
	if err != nil {
		return nil, CommitResult{}, offset, ErrCorrupt
	}
	end := len(data[offset:]) - r.Len()
	if crc32.ChecksumIEEE(payloads.Bytes()) != payloadCRC {
		return nil, CommitResult{}, offset, ErrCorrupt
	}
	if commitSeq != first+uint64(count)-1 {
		return nil, CommitResult{}, offset, ErrCorrupt
	}
	if crc32.ChecksumIEEE(data[offset:offset+end-4]) != batchCRC {
		return nil, CommitResult{}, offset, ErrCorrupt
	}
	sum := sha256.Sum256(data[offset : offset+end])
	return records, CommitResult{FirstSeq: first, CommitSeq: commitSeq, Count: int(count), Checksum: hex.EncodeToString(sum[:])}, offset + end, nil
}

func encodeCheckpoint(id Identity, seq uint64, payload []byte) []byte {
	var b bytes.Buffer
	b.WriteString(checkpointMagic)
	appU32(&b, FormatVersion)
	appStr(&b, id.UnitID)
	appStr(&b, id.World)
	appU64(&b, id.OwnershipEpoch)
	appU64(&b, seq)
	appU64(&b, uint64(len(payload)))
	hash := sha256.Sum256(payload)
	b.Write(hash[:])
	b.Write(payload)
	return b.Bytes()
}

func decodeCheckpoint(data []byte, expected Identity) (uint64, []byte, string, error) {
	r := bytes.NewReader(data)
	magic := make([]byte, 8)
	if _, err := r.Read(magic); err != nil || string(magic) != checkpointMagic {
		return 0, nil, "", ErrCorrupt
	}
	version, err := rdU32(r)
	if err != nil || version != FormatVersion {
		return 0, nil, "", ErrCorrupt
	}
	unitID, err := rdStr(r)
	if err != nil {
		return 0, nil, "", ErrCorrupt
	}
	world, err := rdStr(r)
	if err != nil {
		return 0, nil, "", ErrCorrupt
	}
	epoch, err := rdU64(r)
	if err != nil {
		return 0, nil, "", ErrCorrupt
	}
	seq, err := rdU64(r)
	if err != nil || seq == 0 {
		return 0, nil, "", ErrCorrupt
	}
	plen, err := rdU64(r)
	if err != nil || plen > MaxBatchBytes {
		return 0, nil, "", ErrCorrupt
	}
	hash := make([]byte, 32)
	if _, err := r.Read(hash); err != nil {
		return 0, nil, "", ErrCorrupt
	}
	if unitID != expected.UnitID || world != expected.World {
		return 0, nil, "", ErrIdentityMismatch
	}
	if epoch != expected.OwnershipEpoch {
		return 0, nil, "", ErrEpochMismatch
	}
	if plen != uint64(r.Len()) {
		return 0, nil, "", ErrCorrupt
	}
	payload := make([]byte, plen)
	if _, err := r.Read(payload); err != nil {
		return 0, nil, "", ErrCorrupt
	}
	want := sha256.Sum256(payload)
	if !bytes.Equal(want[:], hash) {
		return 0, nil, "", ErrCorrupt
	}
	return seq, payload, hex.EncodeToString(hash[:]), nil
}

func formatCheckpointFile(seq uint64) string { return fmt.Sprintf("checkpoint-%020d.bin", seq) }
func batchChecksum(raw []byte) string        { sum := sha256.Sum256(raw); return hex.EncodeToString(sum[:]) }
