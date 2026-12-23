package gametunnel

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/WeaveryMC/loom/internal/bentry"
	"github.com/WeaveryMC/loom/internal/transport"
)

const (
	// BDataProtocol is the B-only M4 v2 data stream; v1 stays A+/legacy only.
	BDataProtocol       = bentry.DataProtocolB
	BProtocolVersion    = bentry.TunnelProtocolVer
	BHeaderSchema       = bentry.SchemaTunnelHeader
	MaxBDataHeaderBytes = bentry.MaxTunnelHeaderSize
)

var (
	ErrBTunnelSchema        = errors.New("B_TUNNEL_SCHEMA")
	ErrBTunnelVersion       = errors.New("B_TUNNEL_VERSION")
	ErrBGrantMalformed      = errors.New("B_GRANT_MALFORMED")
	ErrBGrantSignature      = errors.New("B_GRANT_SIGNATURE")
	ErrBGrantExpired        = errors.New("B_GRANT_EXPIRED")
	ErrBGrantReplay         = errors.New("B_GRANT_REPLAY")
	ErrBGrantMismatch       = errors.New("B_GRANT_MISMATCH")
	ErrBRouteStale          = errors.New("B_ROUTE_STALE")
	ErrBModeInvalid         = errors.New("B_MODE_INVALID")
	ErrBWorldMismatch       = errors.New("B_WORLD_MISMATCH")
	ErrBNodeGateUnavailable = errors.New("B_NODE_GATE_UNAVAILABLE")
	ErrBBackendUnavailable  = errors.New("B_BACKEND_UNAVAILABLE")
)

// BDataHeader is the exact compact JSON header for /loom/game-tunnel/0.2.0.
// It uses unit_id + route_version (no route_id). observed_at_ms is
// informational only; freshness comes from signed RouteView/NodeGate.
type BDataHeader struct {
	Schema          string          `json:"schema"`
	ProtocolVersion int             `json:"protocol_version"`
	BridgeID        string          `json:"bridge_id"`
	NodeID          string          `json:"node_id"`
	ConnectionID    string          `json:"connection_id"`
	UnitID          string          `json:"unit_id"`
	RouteVersion    uint64          `json:"route_version"`
	EntryWorld      string          `json:"entry_world"`
	PRAWorld        string          `json:"pr_a_world"`
	Mode            string          `json:"mode"`
	Grant           bentry.Envelope `json:"grant"`
	GrantSHA256     string          `json:"grant_sha256"`
	ObservedAtMs    int64           `json:"observed_at_ms"`
}

// ValidateBDataHeader performs strict structural checks and cross-checks the
// header against the decoded grant payload. Grant signature/keyset/TTL and
// fresh NodeGate state are verified by the B3 node after reading this header.
func ValidateBDataHeader(h BDataHeader) error {
	if h.Schema != BHeaderSchema {
		return fmt.Errorf("%w: schema", ErrBTunnelSchema)
	}
	if h.ProtocolVersion != BProtocolVersion {
		return fmt.Errorf("%w: protocol_version=%d", ErrBTunnelVersion, h.ProtocolVersion)
	}
	if !bentry.ValidControlID(h.BridgeID) || !bentry.ValidControlID(h.NodeID) || !bentry.ValidControlID(h.UnitID) || !bentry.ValidHex128(h.ConnectionID) ||
		!bentry.ValidWorldName(h.EntryWorld) || !bentry.ValidWorldName(h.PRAWorld) || !bentry.ValidSHA256Hex(h.GrantSHA256) || h.RouteVersion == 0 || h.ObservedAtMs <= 0 {
		return fmt.Errorf("%w: header fields", ErrBTunnelSchema)
	}
	if h.Mode != bentry.ModeUnitized {
		return fmt.Errorf("%w: mode", ErrBModeInvalid)
	}
	if err := bentry.ValidateEnvelopeShape(h.Grant, bentry.SchemaSelectionGrant); err != nil {
		return fmt.Errorf("%w: grant envelope", ErrBGrantMalformed)
	}
	hash, raw, err := bentry.GrantSHA256(h.Grant.PayloadB64)
	if err != nil || hash != h.GrantSHA256 {
		return fmt.Errorf("%w: grant_sha256", ErrBGrantMalformed)
	}
	var payload bentry.GrantPayload
	if err := bentry.DecodeStrictJSON(raw, &payload); err != nil {
		return fmt.Errorf("%w: grant payload", ErrBGrantMalformed)
	}
	if payload.Mode != h.Mode {
		return fmt.Errorf("%w: grant mode", ErrBModeInvalid)
	}
	if payload.UnitID != h.UnitID || payload.RouteVersion != h.RouteVersion || payload.EntryWorld != h.EntryWorld || payload.PRAWorld != h.PRAWorld {
		return fmt.Errorf("%w: grant/header binding", ErrBGrantMismatch)
	}
	return nil
}

func readBHeaderLine(reader *bufio.Reader) ([]byte, error) {
	var line []byte
	for {
		fragment, err := reader.ReadSlice('\n')
		if len(line)+len(fragment) > MaxBDataHeaderBytes {
			return nil, fmt.Errorf("%w: header exceeds %d bytes", ErrBTunnelSchema, MaxBDataHeaderBytes)
		}
		line = append(line, fragment...)
		if err == nil {
			break
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("%w: header line unterminated", ErrBTunnelSchema)
		}
		return nil, fmt.Errorf("%w: header read", ErrBTunnelSchema)
	}
	line = line[:len(line)-1]
	if len(line) == 0 || line[0] != '{' || line[len(line)-1] != '}' {
		return nil, fmt.Errorf("%w: header must be one compact JSON object line", ErrBTunnelSchema)
	}
	return line, nil
}

// ReadBDataHeader reads exactly one compact JSON line (<=8192 bytes), rejects
// missing/unknown/duplicate/wrong-type/trailing fields on the header itself,
// validates the header + grant payload binding, and leaves bytes after the
// newline untouched in reader for the raw Minecraft stream.
func ReadBDataHeader(reader *bufio.Reader) (BDataHeader, error) {
	if reader == nil {
		return BDataHeader{}, fmt.Errorf("%w: nil reader", ErrBTunnelSchema)
	}
	line, err := readBHeaderLine(reader)
	if err != nil {
		return BDataHeader{}, err
	}
	var header BDataHeader
	if err := bentry.DecodeStrictJSON(line, &header); err != nil {
		return BDataHeader{}, fmt.Errorf("%w: strict header json", ErrBTunnelSchema)
	}
	if err := ValidateBDataHeader(header); err != nil {
		return BDataHeader{}, err
	}
	return header, nil
}

// WriteBDataHeader validates and writes one compact header line. The caller
// then writes raw Minecraft bytes; the header line is capped at 8192 bytes
// including the terminating newline.
func WriteBDataHeader(writer io.Writer, header BDataHeader) error {
	if writer == nil {
		return fmt.Errorf("%w: nil writer", ErrBTunnelSchema)
	}
	if err := ValidateBDataHeader(header); err != nil {
		return err
	}
	if err := WriteJSONLine(writer, header, MaxBDataHeaderBytes); err != nil {
		if errors.Is(err, ErrLineTooLong) {
			return fmt.Errorf("%w: header exceeds %d bytes", ErrBTunnelSchema, MaxBDataHeaderBytes)
		}
		return err
	}
	return nil
}

// OpenBDataStream opens the B-only /loom/game-tunnel/0.2.0 stream and writes the
// exact v2 header. It never falls back to v1.
func OpenBDataStream(ctx context.Context, ingressNode transport.Transport, nodeAddress string, header BDataHeader) (transport.Stream, error) {
	if ingressNode == nil || nodeAddress == "" {
		return nil, fmt.Errorf("%w: ingress transport/address required", ErrBTunnelSchema)
	}
	if err := ValidateBDataHeader(header); err != nil {
		return nil, err
	}
	stream, err := ingressNode.OpenStream(ctx, nodeAddress, BDataProtocol)
	if err != nil {
		return nil, err
	}
	if err := WriteBDataHeader(stream, header); err != nil {
		_ = stream.Close()
		return nil, err
	}
	return stream, nil
}

// MarshalBDataHeader returns the compact JSON line bytes without writing;
// useful for lab peers and strict golden tests.
func MarshalBDataHeader(header BDataHeader) ([]byte, error) {
	if err := ValidateBDataHeader(header); err != nil {
		return nil, err
	}
	line, err := json.Marshal(header)
	if err != nil {
		return nil, err
	}
	line = append(line, '\n')
	if len(line) > MaxBDataHeaderBytes {
		return nil, fmt.Errorf("%w: header exceeds %d bytes", ErrBTunnelSchema, MaxBDataHeaderBytes)
	}
	return line, nil
}
