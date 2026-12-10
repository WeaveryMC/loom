package worldstore

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math"

	"github.com/WeaveryMC/loom/internal/region"
)

const entryHeaderSize = 42

func encodeRegionKey(id region.ID) []byte {
	key := make([]byte, 1, 1+len(id.World)+8)
	key[0] = byte(len(id.World))
	key = append(key, id.World...)
	key = binary.BigEndian.AppendUint32(key, uint32(int32(id.X)))
	return binary.BigEndian.AppendUint32(key, uint32(int32(id.Z)))
}

func decodeRegionKey(key []byte) (region.ID, error) {
	if len(key) < 10 || int(key[0]) != len(key)-9 || key[0] > maxWorldBytes {
		return region.ID{}, corruptf("invalid Region key")
	}
	worldEnd := 1 + int(key[0])
	id := region.ID{
		World: string(key[1:worldEnd]),
		X:     int(int32(binary.BigEndian.Uint32(key[worldEnd:]))),
		Z:     int(int32(binary.BigEndian.Uint32(key[worldEnd+4:]))),
	}
	if err := id.Validate(); err != nil || id.World == "." || id.World == ".." {
		return region.ID{}, corruptf("invalid world in Region key")
	}
	return id, nil
}

func encodeChunkKey(chunk Chunk) []byte {
	key := binary.BigEndian.AppendUint32(encodeRegionKey(chunk.Region), uint32(chunk.X))
	return binary.BigEndian.AppendUint32(key, uint32(chunk.Z))
}

func encodeOperationKey(id region.ID, writer string, operation [16]byte) []byte {
	key := append(encodeRegionKey(id), byte(len(writer)))
	key = append(key, writer...)
	return append(key, operation[:]...)
}

func encodeEntryKey(regionKey []byte, sequence uint64) []byte {
	return binary.BigEndian.AppendUint64(bytes.Clone(regionKey), sequence)
}

func encodeIndex(instance [16]byte, domain string, key []byte, sequence uint64) []byte {
	body := make([]byte, 0, 8+sha256.Size)
	body = binary.BigEndian.AppendUint64(body, sequence)
	return withDigest(instance, domain, key, body)
}

func decodeIndex(raw []byte, instance [16]byte, domain string, key []byte) (uint64, error) {
	if len(raw) != 8+sha256.Size || !hasDigest(instance, domain, key, raw) {
		return 0, corruptf("journal index checksum mismatch or truncated value")
	}
	sequence := binary.BigEndian.Uint64(raw)
	if sequence == 0 || sequence > math.MaxInt64 {
		return 0, corruptf("invalid indexed sequence %d", sequence)
	}
	return sequence, nil
}

func encodeEntry(instance [16]byte, entry Entry) ([]byte, error) {
	write := entry.Write
	body := make([]byte, 0, entryHeaderSize+len(write.Writer)+len(write.Payload)+sha256.Size)
	body = append(body, entryFormat, byte(len(write.Writer)))
	body = binary.BigEndian.AppendUint32(body, uint32(write.Chunk.X))
	body = binary.BigEndian.AppendUint32(body, uint32(write.Chunk.Z))
	body = binary.BigEndian.AppendUint64(body, write.Epoch)
	body = binary.BigEndian.AppendUint64(body, write.PreviousSequence)
	body = append(body, write.OperationID[:]...)
	body = append(body, write.Writer...)
	body = append(body, write.Payload...)
	key := encodeEntryKey(encodeRegionKey(write.Chunk.Region), entry.Receipt.Sequence)
	return withDigest(instance, entryDomain, key, body), nil
}

// The payload returned here aliases the transaction's page. Only callers that
// leave the transaction need a copy.
func decodeEntry(instance [16]byte, id region.ID, sequence uint64, raw []byte, expectedChunk *Chunk) (Entry, error) {
	if len(raw) <= entryHeaderSize+sha256.Size || len(raw) > entryHeaderSize+maxWriterBytes+MaxPayloadBytes+sha256.Size ||
		raw[0] != entryFormat || sequence == 0 || sequence > math.MaxInt64 {
		return Entry{}, corruptf("invalid entry framing at sequence %d", sequence)
	}
	payloadStart := entryHeaderSize + int(raw[1])
	payloadEnd := len(raw) - sha256.Size
	if payloadStart >= payloadEnd || !hasDigest(instance, entryDomain, encodeEntryKey(encodeRegionKey(id), sequence), raw) {
		return Entry{}, corruptf("entry checksum mismatch or truncated payload at sequence %d", sequence)
	}
	write := Write{
		Chunk:  Chunk{Region: id, X: int32(binary.BigEndian.Uint32(raw[2:])), Z: int32(binary.BigEndian.Uint32(raw[6:]))},
		Writer: string(raw[entryHeaderSize:payloadStart]), Epoch: binary.BigEndian.Uint64(raw[10:]),
		PreviousSequence: binary.BigEndian.Uint64(raw[18:]), Payload: raw[payloadStart:payloadEnd],
	}
	copy(write.OperationID[:], raw[26:42])
	if err := write.Validate(); err != nil || write.PreviousSequence >= sequence ||
		expectedChunk != nil && *expectedChunk != write.Chunk {
		return Entry{}, corruptf("invalid committed write at sequence %d", sequence)
	}
	return Entry{Write: write, Receipt: Receipt{Sequence: sequence, Checksum: sha256.Sum256(write.Payload)}}, nil
}

func withDigest(instance [16]byte, domain string, key, body []byte) []byte {
	hash := sha256.New()
	_, _ = hash.Write([]byte(domain))
	_, _ = hash.Write(instance[:])
	_, _ = hash.Write(key)
	_, _ = hash.Write(body)
	return hash.Sum(body)
}

func hasDigest(instance [16]byte, domain string, key, raw []byte) bool {
	end := len(raw) - sha256.Size
	hash := sha256.New()
	_, _ = hash.Write([]byte(domain))
	_, _ = hash.Write(instance[:])
	_, _ = hash.Write(key)
	_, _ = hash.Write(raw[:end])
	return bytes.Equal(raw[end:], hash.Sum(nil))
}
