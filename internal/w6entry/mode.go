package w6entry

import (
	"fmt"
)

// ModeRecord is the authoritative mode record in the world's resident
// authority (legacy authority for legacy worlds; W1 authority for unitized).
type ModeRecord struct {
	WorldID        string `json:"world_id"`
	Mode           Mode   `json:"mode"`
	CutoverID      string `json:"cutover_id,omitempty"`
	Generation     uint64 `json:"generation"`
	AuthorityEpoch uint64 `json:"authority_epoch"`
}

// ModeMarker is the non-authoritative world-directory guard/fingerprint. It
// must match the authority record; it never promotes mode by itself.
type ModeMarker struct {
	WorldID   string `json:"world_id"`
	Mode      Mode   `json:"mode"`
	CutoverID string `json:"cutover_id,omitempty"`
	Version   uint64 `json:"version"`
}

type AuthorityModeSource interface {
	Mode(worldID string) (ModeRecord, error)
}

type WorldMarkerReader interface {
	ReadMarker(worldID string) (ModeMarker, error)
}

// ModeGuard enforces the W6 mode contract: authoritative authority mode record
// plus world marker guard, configured mode, and no automatic repair on crash
// mismatch. It is read-only.
type ModeGuard struct {
	Authority AuthorityModeSource
	Marker    WorldMarkerReader
}

func (g *ModeGuard) Preflight(configured Mode, worldID string) error {
	if !configured.valid() || worldID == "" {
		return fmt.Errorf("%w: invalid configured mode/world", ErrModeMismatch)
	}
	if g == nil || g.Authority == nil || g.Marker == nil {
		return fmt.Errorf("%w: mode sources unavailable", ErrModeMismatch)
	}
	rec, err := g.Authority.Mode(worldID)
	if err != nil || rec.WorldID != worldID || !rec.Mode.valid() {
		return fmt.Errorf("%w: authority mode unavailable", ErrModeMismatch)
	}
	if rec.Mode != configured {
		return fmt.Errorf("%w: authority=%s configured=%s", ErrModeMismatch, rec.Mode, configured)
	}
	marker, err := g.Marker.ReadMarker(worldID)
	if err != nil {
		if rec.Mode == ModeUnitized {
			return fmt.Errorf("%w: unitized authority without marker", ErrCutoverRecovery)
		}
		return fmt.Errorf("%w: world marker unavailable", ErrModeMismatch)
	}
	if marker.WorldID != worldID || !marker.Mode.valid() {
		return fmt.Errorf("%w: marker world/mode invalid", ErrModeMismatch)
	}
	if marker.Mode != configured {
		return fmt.Errorf("%w: marker=%s configured=%s", ErrModeMismatch, marker.Mode, configured)
	}
	if marker.Mode != rec.Mode || marker.CutoverID != rec.CutoverID {
		return fmt.Errorf("%w: authority/marker mismatch (authority=%s/%s marker=%s/%s)", ErrCutoverRecovery, rec.Mode, rec.CutoverID, marker.Mode, marker.CutoverID)
	}
	return nil
}

// ValidateFacade enforces the explicit W6 mode/transport boundary. The t142
// authority-backed gRPC adapter (FacadeUnitizedGRPC) is an explicit unitized
// transport over the same W5 PlayerSessionService facade; it is not a legacy
// facade and must never be selected as an automatic fallback. Legacy gRPC /
// sessions.db remains legacy-only. W6 only labels/checks this boundary; it does
// not implement or merge the gRPC server.
func (g *ModeGuard) ValidateFacade(mode Mode, kind FacadeKind) error {
	switch {
	case !mode.valid():
		return fmt.Errorf("%w: unknown mode", ErrModeMismatch)
	case mode == ModeUnitized && (kind == FacadeUnitized || kind == FacadeUnitizedGRPC):
		return nil
	case mode == ModeUnitized && kind == FacadeLegacy:
		return fmt.Errorf("%w: %s", ErrLegacyFacadeUnitized, kind)
	case mode == ModeLegacy && kind == FacadeLegacy:
		return nil
	case mode == ModeLegacy && (kind == FacadeUnitized || kind == FacadeUnitizedGRPC):
		return fmt.Errorf("%w: %s on legacy world", ErrModeMismatch, kind)
	default:
		return fmt.Errorf("%w: unknown facade %s", ErrModeMismatch, kind)
	}
}

// W5FacadeLegacyBoundary documents/identifies the W5 legacy gRPC/db surface;
// it remains legacy and must not be used for unitized worlds. The explicit
// unitized gRPC transport is t142 AuthorityPlayerSession (FacadeUnitizedGRPC),
// not a fallback from legacy. W6 itself does not implement or merge the server.
const W5FacadeLegacyBoundary = "W5 legacy sessions.db/PlayerSessionAuthority gRPC remains legacy-only; unitized transport must explicitly select t142 AuthorityPlayerSession (FacadeUnitizedGRPC) over W5 PlayerSessions facade; no automatic fallback; no production gRPC deployment in W6"

// UnitizedGRPCAuthorityAdapter names the explicit W6/PR #77 t142 adapter
// boundary that W6 mode wiring must select for a unitized gRPC transport.
const UnitizedGRPCAuthorityAdapter = "t142 AuthorityPlayerSession (PR #77), explicit unitized-only adapter over W5 Store.PlayerSessions"
