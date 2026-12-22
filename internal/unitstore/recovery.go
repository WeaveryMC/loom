package unitstore

import (
	"os"
	"path/filepath"
)

func validateManifest(m Manifest, id Identity) error {
	if m.FormatVersion != FormatVersion {
		return ErrCorrupt
	}
	if m.UnitID != id.UnitID || m.World != id.World {
		return ErrIdentityMismatch
	}
	if m.OwnershipEpoch != id.OwnershipEpoch {
		return ErrEpochMismatch
	}
	if m.CheckpointSeq > m.CommittedSeq {
		return ErrCorrupt
	}
	if m.CommittedSeq == 0 {
		if m.CommittedChecksum != "" {
			return ErrCorrupt
		}
	} else if m.CommittedChecksum == "" {
		return ErrCorrupt
	}
	if m.CheckpointSeq == 0 {
		if m.CheckpointChecksum != "" || m.CheckpointFile != "" || m.CheckpointSize != 0 {
			return ErrCorrupt
		}
	} else {
		if m.CheckpointChecksum == "" || m.CheckpointFile == "" || m.CheckpointSize <= 0 {
			return ErrCorrupt
		}
		if m.CheckpointFile != formatCheckpointFile(m.CheckpointSeq) {
			return ErrCorrupt
		}
	}
	return nil
}

func (s *Store) loadCheckpoint() ([]byte, error) {
	m := s.manifest
	if m.CheckpointSeq == 0 {
		return nil, nil
	}
	raw, err := os.ReadFile(filepath.Join(s.checkpointPathDir, m.CheckpointFile))
	if err != nil {
		return nil, ErrCorrupt
	}
	seq, payload, checksum, err := decodeCheckpoint(raw, s.identity)
	if err != nil {
		return nil, err
	}
	if seq != m.CheckpointSeq || checksum != m.CheckpointChecksum || int64(len(raw)) != m.CheckpointSize {
		return nil, ErrCorrupt
	}
	return payload, nil
}

func (s *Store) recover() (recoveryInternal, error) {
	if err := validateManifest(s.manifest, s.identity); err != nil {
		return recoveryInternal{}, err
	}
	checkpointPayload, err := s.loadCheckpoint()
	if err != nil {
		return recoveryInternal{}, err
	}
	data, err := os.ReadFile(s.walPath)
	if err != nil {
		if os.IsNotExist(err) {
			data = nil
		} else {
			return recoveryInternal{}, err
		}
	}
	manifest := s.manifest
	offset := 0
	lastSeq := uint64(0)
	lastChecksum := ""
	lastEnd := 0
	checkpointBoundary := manifest.CheckpointSeq == 0
	var replay []Record
	for offset < len(data) {
		records, res, end, err := DecodeBatchAt(data, offset, s.identity)
		if err != nil {
			if lastSeq < manifest.CommittedSeq {
				return recoveryInternal{}, err
			}
			// Only an uncommitted/incomplete tail may be truncated.
			break
		}
		if res.FirstSeq != lastSeq+1 {
			if lastSeq < manifest.CommittedSeq {
				return recoveryInternal{}, ErrCorrupt
			}
			break
		}
		if res.CommitSeq > manifest.CommittedSeq {
			// Complete batches beyond the durable manifest committed_seq are uncommitted (crash before manifest/ack).
			break
		}
		lastSeq = res.CommitSeq
		lastChecksum = res.Checksum
		lastEnd = end
		if res.CommitSeq == manifest.CheckpointSeq {
			checkpointBoundary = true
		}
		offset = end
		if res.CommitSeq > manifest.CheckpointSeq {
			replay = append(replay, records...)
		}
	}
	if lastSeq < manifest.CommittedSeq {
		return recoveryInternal{}, ErrCorrupt
	}
	if manifest.CommittedSeq > 0 {
		if lastSeq != manifest.CommittedSeq || lastChecksum != manifest.CommittedChecksum {
			return recoveryInternal{}, ErrCorrupt
		}
	} else if lastSeq != 0 || lastChecksum != "" {
		return recoveryInternal{}, ErrCorrupt
	}
	if manifest.CheckpointSeq > lastSeq || !checkpointBoundary {
		return recoveryInternal{}, ErrCorrupt
	}
	truncatedBytes := int64(len(data) - lastEnd)
	if truncatedBytes < 0 {
		return recoveryInternal{}, ErrCorrupt
	}
	if truncatedBytes > 0 {
		if err := s.wal.Truncate(int64(lastEnd)); err != nil {
			return recoveryInternal{}, err
		}
		if err := s.wal.Sync(); err != nil {
			return recoveryInternal{}, err
		}
		if err := syncDir(filepath.Dir(s.walPath)); err != nil {
			return recoveryInternal{}, err
		}
	}
	rec := Recovery{Identity: s.identity, CommittedSeq: manifest.CommittedSeq, CommittedChecksum: manifest.CommittedChecksum,
		CheckpointSeq: manifest.CheckpointSeq, CheckpointChecksum: manifest.CheckpointChecksum,
		CheckpointPayload: checkpointPayload, Records: replay, TruncatedTailBytes: truncatedBytes}
	return recoveryInternal{Recovery: rec, manifest: manifest}, nil
}
