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
}

func NewID() (string, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(id[:]), nil
}

func (metadata Metadata) validate() error {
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
	if metadata.Size <= 0 || metadata.Size > MaxPayloadBytes {
		return ErrPayloadTooLarge
	}
	if !checksumPattern.MatchString(metadata.Checksum) || metadata.CreatedAt.IsZero() {
		return ErrInvalid
	}
	return nil
}

func (query Query) matches(metadata Metadata) bool {
	return query.ID == metadata.ID && query.Source == metadata.Source && query.Target == metadata.Target &&
		query.Region == metadata.Region && query.Epoch == metadata.Epoch
}
