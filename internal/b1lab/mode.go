package b1lab

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"github.com/WeaveryMC/loom/internal/bentry"
	"github.com/WeaveryMC/loom/internal/w6entry"
)

type modeDocument struct {
	Authority struct {
		WorldID        string `json:"world_id"`
		Mode           string `json:"mode"`
		CutoverID      string `json:"cutover_id"`
		Generation     uint64 `json:"generation"`
		AuthorityEpoch uint64 `json:"authority_epoch"`
	} `json:"authority"`
	Marker struct {
		WorldID   string `json:"world_id"`
		Mode      string `json:"mode"`
		CutoverID string `json:"cutover_id"`
		Version   uint64 `json:"version"`
	} `json:"marker"`
}

func defaultModeDocument(world string) modeDocument {
	var doc modeDocument
	doc.Authority.WorldID = world
	doc.Authority.Mode = string(w6entry.ModeUnitized)
	doc.Authority.CutoverID = "b1-lab"
	doc.Authority.Generation = 1
	doc.Authority.AuthorityEpoch = 1
	doc.Marker.WorldID = world
	doc.Marker.Mode = string(w6entry.ModeUnitized)
	doc.Marker.CutoverID = "b1-lab"
	doc.Marker.Version = 1
	return doc
}

func loadModeFile(path string) (modeDocument, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return modeDocument{}, fmt.Errorf("mode file unavailable: %w", err)
	}
	var doc modeDocument
	if err := bentry.DecodeStrictJSON(raw, &doc); err != nil {
		return modeDocument{}, fmt.Errorf("mode file malformed: %w", err)
	}
	if doc.Authority.WorldID == "" || doc.Authority.WorldID != doc.Marker.WorldID || doc.Authority.CutoverID == "" || doc.Authority.CutoverID != doc.Marker.CutoverID {
		return modeDocument{}, errors.New("mode authority/marker mismatch")
	}
	if doc.Authority.Mode != string(w6entry.ModeUnitized) && doc.Authority.Mode != string(w6entry.ModeLegacy) {
		return modeDocument{}, errors.New("mode authority invalid")
	}
	if doc.Marker.Mode != string(w6entry.ModeUnitized) && doc.Marker.Mode != string(w6entry.ModeLegacy) {
		return modeDocument{}, errors.New("mode marker invalid")
	}
	if doc.Authority.Mode != doc.Marker.Mode {
		return modeDocument{}, errors.New("mode authority/marker mode mismatch")
	}
	if doc.Authority.Generation == 0 || doc.Authority.AuthorityEpoch == 0 || doc.Marker.Version == 0 {
		return modeDocument{}, errors.New("mode counters must be nonzero")
	}
	return doc, nil
}

func ensureModeFile(path, world string) error {
	if _, err := os.Stat(path); err == nil {
		_, err := loadModeFile(path)
		return err
	}
	raw, err := json.MarshalIndent(defaultModeDocument(world), "", "  ")
	if err != nil {
		return err
	}
	return writeFileMode(path, raw, 0o600)
}

// modeSource reads the lab authority/marker JSON on every ModeGuard call. A
// missing/malformed/unknown field file fails closed; editing it to legacy or a
// mismatched cutover makes unitized admission reject immediately without restart.
type modeSource struct{ path string }

func (m modeSource) Mode(worldID string) (w6entry.ModeRecord, error) {
	doc, err := loadModeFile(m.path)
	if err != nil || doc.Authority.WorldID != worldID {
		return w6entry.ModeRecord{}, fmt.Errorf("%w: %v", w6entry.ErrModeMismatch, err)
	}
	return w6entry.ModeRecord{WorldID: doc.Authority.WorldID, Mode: w6entry.Mode(doc.Authority.Mode), CutoverID: doc.Authority.CutoverID, Generation: doc.Authority.Generation, AuthorityEpoch: doc.Authority.AuthorityEpoch}, nil
}

func (m modeSource) ReadMarker(worldID string) (w6entry.ModeMarker, error) {
	doc, err := loadModeFile(m.path)
	if err != nil || doc.Marker.WorldID != worldID {
		return w6entry.ModeMarker{}, fmt.Errorf("%w: %v", w6entry.ErrModeMismatch, err)
	}
	return w6entry.ModeMarker{WorldID: doc.Marker.WorldID, Mode: w6entry.Mode(doc.Marker.Mode), CutoverID: doc.Marker.CutoverID, Version: doc.Marker.Version}, nil
}
