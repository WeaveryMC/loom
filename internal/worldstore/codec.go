package worldstore

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math"

	"github.com/WeaveryMC/loom/internal/region"
)

const (
	entryHeaderSizeV1 = 42
	entryHeaderSize   = 43
)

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
	key = binary.BigEndian.AppendUint32(key, uint32(chunk.Z))
	if chunk.Type != ChunkData {
		// CHUNK_DATA keeps the original v1 key layout so existing journals remain
		// readable. Other payload kinds extend the key with their type byte.
		key = append(key, byte(chunk.Type))
	}
	return key
}

func decodeChunkKey(key []byte) (Chunk, error) {
	if len(key) < 10 {
		return Chunk{}, corruptf("truncated chunk index key")
	}
	regionKeyLen := 1 + int(key[0]) + 8
	if len(key) != regionKeyLen+8 && len(key) != regionKeyLen+9 {
		return Chunk{}, corruptf("invalid chunk index key length")
	}
	id, err := decodeRegionKey(key[:regionKeyLen])
	if err != nil {
		return Chunk{}, err
	}
	tail := key[regionKeyLen:]
	chunk := Chunk{Region: id, X: int32(binary.BigEndian.Uint32(tail[0:4])), Z: int32(binary.BigEndian.Uint32(tail[4:8]))}
	if len(tail) == 9 {
		chunk.Type = ChunkType(tail[8])
		if chunk.Type == ChunkData {
			return Chunk{}, corruptf("non-canonical CHUNK_DATA key")
		}
	}
	if err := chunk.Validate(); err != nil {
		return Chunk{}, corruptf("invalid chunk index key: %v", err)
	}
	return chunk, nil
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
	body = append(body, entryFormat, byte(len(write.Writer)), byte(write.Chunk.Type))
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
	if len(raw) <= entryHeaderSizeV1+sha256.Size || len(raw) > entryHeaderSize+maxWriterBytes+MaxPayloadBytes+sha256.Size ||
		sequence == 0 || sequence > math.MaxInt64 {
		return Entry{}, corruptf("invalid entry framing at sequence %d", sequence)
	}
	headerSize := 0
	chunkType := ChunkData
	switch raw[0] {
	case entryFormatV1:
		headerSize = entryHeaderSizeV1
	case entryFormat:
		headerSize = entryHeaderSize
		chunkType = ChunkType(raw[2])
		if err := chunkType.Validate(); err != nil {
			return Entry{}, corruptf("invalid chunk type in entry at sequence %d", sequence)
		}
	default:
		return Entry{}, corruptf("unsupported entry format %d at sequence %d", raw[0], sequence)
	}
	payloadStart := headerSize + int(raw[1])
	payloadEnd := len(raw) - sha256.Size
	if raw[1] == 0 || payloadStart >= payloadEnd || !hasDigest(instance, entryDomain, encodeEntryKey(encodeRegionKey(id), sequence), raw) {
		return Entry{}, corruptf("entry checksum mismatch or truncated payload at sequence %d", sequence)
	}
	var x, z int32
	var epoch, previous uint64
	operationOffset := 0
	if raw[0] == entryFormatV1 {
		x = int32(binary.BigEndian.Uint32(raw[2:6]))
		z = int32(binary.BigEndian.Uint32(raw[6:10]))
		epoch = binary.BigEndian.Uint64(raw[10:18])
		previous = binary.BigEndian.Uint64(raw[18:26])
		operationOffset = 26
	} else {
		x = int32(binary.BigEndian.Uint32(raw[3:7]))
		z = int32(binary.BigEndian.Uint32(raw[7:11]))
		epoch = binary.BigEndian.Uint64(raw[11:19])
		previous = binary.BigEndian.Uint64(raw[19:27])
		operationOffset = 27
	}
	write := Write{
		Chunk:  Chunk{Region: id, Type: chunkType, X: x, Z: z},
		Writer: string(raw[headerSize:payloadStart]), Epoch: epoch,
		PreviousSequence: previous, Payload: raw[payloadStart:payloadEnd],
	}
	copy(write.OperationID[:], raw[operationOffset:operationOffset+16])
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
