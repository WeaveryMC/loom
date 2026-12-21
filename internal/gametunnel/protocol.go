// Package gametunnel defines the wire contract shared by the public game
// ingress and the node-side game tunnel. It is deliberately transport-only:
// it carries raw Minecraft TCP bytes and never interprets them.
package gametunnel

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

const (
	// ControlProtocol is opened by a node to register routes/readiness.
	ControlProtocol = "/loom/game-node/0.1.0"
	// DataProtocol is opened by the ingress, one stream per player TCP connection.
	DataProtocol = "/loom/game-tunnel/0.1.0"
	// ProtocolVersion is the only wire version understood by this prototype.
	ProtocolVersion = 1
	// MaxControlLineBytes bounds one registration/ack JSON line.
	MaxControlLineBytes = 8192
	// MaxDataHeaderBytes bounds the data stream's first JSON line.
	MaxDataHeaderBytes = 4096
)

var (
	// ErrLineTooLong is returned when a JSON line exceeds the configured bound.
	ErrLineTooLong = errors.New("json line too long")
	// ErrEmptyLine is returned for a blank JSON line.
	ErrEmptyLine = errors.New("empty json line")
)

// Registration is a node's registration/heartbeat over the control stream.
// Ready may only be true after the node has reached real gameplay admission;
// the ingress additionally requires the node to be the placement owner.
type Registration struct {
	ProtocolVersion  int      `json:"protocol_version"`
	NodeID           string   `json:"node_id"`
	Unit             string   `json:"unit,omitempty"`
	RouteIDs         []string `json:"route_ids"`
	Ready            bool     `json:"ready"`
	Sequence         uint64   `json:"sequence"`
	ObservedAtMillis int64    `json:"observed_at_ms"`
	ListenAddresses  []string `json:"listen_addresses,omitempty"`
	RelayAddress     string   `json:"relay_address,omitempty"`
}

// RegistrationAck is the ingress's response to one registration line.
type RegistrationAck struct {
	ProtocolVersion  int      `json:"protocol_version"`
	OK               bool     `json:"ok"`
	AcceptedRouteIDs []string `json:"accepted_route_ids,omitempty"`
	Reason           string   `json:"reason,omitempty"`
}

// DataHeader is the first JSON line on every /loom/game-tunnel stream. The
// bytes after the newline are the unmodified player TCP stream.
type DataHeader struct {
	ProtocolVersion  int    `json:"protocol_version"`
	RouteID          string `json:"route_id"`
	NodeID           string `json:"node_id"`
	ConnectionID     string `json:"connection_id"`
	ObservedAtMillis int64  `json:"observed_at_ms"`
}

// WriteJSONLine writes one compact JSON value followed by a newline. The
// encoded line (including the newline) must not exceed maxBytes.
func WriteJSONLine(writer io.Writer, value any, maxBytes int) error {
	if writer == nil {
		return errors.New("writer is required")
	}
	if maxBytes <= 0 {
		return errors.New("maxBytes must be positive")
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("marshal json line: %w", err)
	}
	if len(encoded)+1 > maxBytes {
		return fmt.Errorf("%w: %d bytes exceeds %d", ErrLineTooLong, len(encoded)+1, maxBytes)
	}
	line := make([]byte, 0, len(encoded)+1)
	line = append(line, encoded...)
	line = append(line, '\n')
	for len(line) > 0 {
		written, err := writer.Write(line)
		if err != nil {
			return err
		}
		if written <= 0 {
			return io.ErrShortWrite
		}
		line = line[written:]
	}
	return nil
}

// ReadJSONLine reads one newline-delimited JSON value with a hard byte bound.
// It returns io.EOF only when the stream ended before any bytes were read.
func ReadJSONLine(reader *bufio.Reader, destination any, maxBytes int) error {
	if reader == nil {
		return errors.New("reader is required")
	}
	if destination == nil {
		return errors.New("destination is required")
	}
	if maxBytes <= 0 {
		return errors.New("maxBytes must be positive")
	}
	var line []byte
	for {
		fragment, err := reader.ReadSlice('\n')
		if len(line)+len(fragment) > maxBytes {
			return fmt.Errorf("%w: exceeds %d bytes", ErrLineTooLong, maxBytes)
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
				return io.EOF
			}
			return io.ErrUnexpectedEOF
		}
		return err
	}
	line = bytes.TrimSuffix(line, []byte{'\n'})
	line = bytes.TrimSuffix(line, []byte{'\r'})
	if len(line) == 0 {
		return ErrEmptyLine
	}
	if err := json.Unmarshal(line, destination); err != nil {
		return fmt.Errorf("decode json line: %w", err)
	}
	return nil
}
