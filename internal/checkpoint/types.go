// Package checkpoint stores immutable Region checkpoints separately from lease authority.
package checkpoint

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"math"
	"regexp"
	"time"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/region"
)

const (
	FormatVersion   = 1
	MaxPayloadBytes = 256 << 20
)

var (
	ErrNotFound        = errors.New("checkpoint not found")
	ErrAlreadyExists   = errors.New("checkpoint already exists")
	ErrInvalid         = errors.New("invalid checkpoint")
	ErrChecksum        = errors.New("checkpoint checksum mismatch")
	ErrPayloadTooLarge = errors.New("checkpoint payload is too large")
	ErrNotConfirmed    = errors.New("checkpoint restore is not confirmed")
)

var checkpointIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)
var checksumPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

type Metadata struct {
	FormatVersion uint64    `json:"format_version"`
	ID            string    `json:"id"`
	Region        region.ID `json:"region"`
	Epoch         uint64    `json:"epoch"`
	Source        string    `json:"source"`
	Target        string    `json:"target"`
	Size          int64     `json:"size"`
	Checksum      string    `json:"checksum"`
	CreatedAt     time.Time `json:"created_at"`
}

type Query struct {
	ID     string
	Source string
	Target string
	Region region.ID
	Epoch  uint64
	// Checksum optionally selects the exact payload checksum. Empty is a wildcard;
	// a nonempty value must be a lowercase SHA-256 and match the stored metadata.
	Checksum string
}

// Receipt is persisted separately so checkpoint metadata and payload remain immutable.
// It binds the identity, epoch, checksum, and creation time of the exact checkpoint
// that was restored, so a receipt cannot be reused for different payload bytes.
type Receipt struct {
	FormatVersion uint64    `json:"format_version"`
	CheckpointID  string    `json:"checkpoint_id"`
	Region        region.ID `json:"region"`
	Epoch         uint64    `json:"epoch"`
	Source        string    `json:"source"`
	Target        string    `json:"target"`
	Checksum      string    `json:"checksum"`
	CreatedAt     time.Time `json:"created_at"`
	RestoredAt    time.Time `json:"restored_at"`
}

func NewID() (string, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(id[:]), nil
}

func (metadata Metadata) Validate() error {
	if metadata.FormatVersion != FormatVersion || !checkpointIDPattern.MatchString(metadata.ID) {
		return ErrInvalid
	}
	if err := metadata.Region.Validate(); err != nil {
		return errors.Join(ErrInvalid, err)
	}
	if metadata.Epoch == 0 || metadata.Epoch > math.MaxInt64 ||
		!authority.ValidNodeID(metadata.Source) || !authority.ValidNodeID(metadata.Target) || metadata.Source == metadata.Target {
		return ErrInvalid
	}
	if metadata.Size <= 0 {
		return ErrInvalid
	}
	if metadata.Size > MaxPayloadBytes {
		return ErrPayloadTooLarge
	}
	if !checksumPattern.MatchString(metadata.Checksum) || metadata.CreatedAt.IsZero() {
		return ErrInvalid
	}
	return nil
}

func (query Query) validate() error {
	if !checkpointIDPattern.MatchString(query.ID) || query.Epoch == 0 || query.Epoch > math.MaxInt64 ||
		!authority.ValidNodeID(query.Source) || !authority.ValidNodeID(query.Target) || query.Source == query.Target {
		return ErrInvalid
	}
	if query.Checksum != "" && !checksumPattern.MatchString(query.Checksum) {
		return ErrInvalid
	}
	if err := query.Region.Validate(); err != nil {
		return errors.Join(ErrInvalid, err)
	}
	return nil
}

func (query Query) matches(metadata Metadata) bool {
	return query.ID == metadata.ID && query.Source == metadata.Source && query.Target == metadata.Target &&
		query.Region == metadata.Region && query.Epoch == metadata.Epoch &&
		(query.Checksum == "" || query.Checksum == metadata.Checksum)
}

func newReceipt(metadata Metadata, restoredAt time.Time) Receipt {
	return Receipt{
		FormatVersion: FormatVersion, CheckpointID: metadata.ID, Region: metadata.Region, Epoch: metadata.Epoch,
		Source: metadata.Source, Target: metadata.Target, Checksum: metadata.Checksum,
		CreatedAt: metadata.CreatedAt.UTC(), RestoredAt: restoredAt.UTC(),
	}
}

func (receipt Receipt) validate(metadata Metadata) error {
	if receipt.FormatVersion != FormatVersion || receipt.RestoredAt.IsZero() ||
		receipt.CreatedAt.IsZero() || !checksumPattern.MatchString(receipt.Checksum) {
		return ErrInvalid
	}
	query := Query{
		ID: receipt.CheckpointID, Source: receipt.Source, Target: receipt.Target, Region: receipt.Region,
		Epoch: receipt.Epoch, Checksum: receipt.Checksum,
	}
	if err := query.validate(); err != nil {
		return err
	}
	if !query.matches(metadata) || !receipt.CreatedAt.Equal(metadata.CreatedAt) {
		return ErrInvalid
	}
	return nil
}
