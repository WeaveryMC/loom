package worldstore

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math"

	"github.com/WeaveryMC/loom/internal/region"
)

// Snapshot entry layout. The body covered by the digest is:
//
//	format | writer length | chunk count | epoch | previous sequence |
//	operation ID | payload checksum | SnapshotFormatV1 | writer | payload
//
// The Region and Region-wide sequence live in the entry key.
const (
	snapshotEntryFormat = 1

	snapshotEntryWriterLengthOffset = 1
	snapshotEntryChunkCountOffset   = 2
	snapshotEntryEpochOffset        = 6
	snapshotEntryPreviousOffset     = 14
	snapshotEntryOperationOffset    = 22
	snapshotEntryChecksumOffset     = 38
	snapshotEntryMarkerOffset       = 70
	snapshotEntryHeaderSize         = snapshotEntryMarkerOffset + len(SnapshotFormatV1)
)

func encodeSnapshotEntry(instance [16]byte, snapshot Snapshot) ([]byte, error) {
	write := snapshot.Write
	body := make([]byte, 0, snapshotEntryHeaderSize+len(write.Writer)+len(write.Payload)+sha256.Size)
	body = append(body, snapshotEntryFormat, byte(len(write.Writer)))
	body = binary.BigEndian.AppendUint32(body, write.ChunkCount)
	body = binary.BigEndian.AppendUint64(body, write.Epoch)
	body = binary.BigEndian.AppendUint64(body, write.PreviousSequence)
	body = append(body, write.OperationID[:]...)
	body = append(body, snapshot.Receipt.Checksum[:]...)
	body = append(body, SnapshotFormatV1...)
	body = append(body, write.Writer...)
	body = append(body, write.Payload...)
	key := encodeEntryKey(encodeRegionKey(write.Region), snapshot.Receipt.Sequence)
	return withDigest(instance, snapshotEntryDomain, key, body), nil
}

// decodeSnapshotEntryHead reads only the fence metadata of a snapshot entry.
// Callers on the append path cannot re-hash a 64 MiB payload for every chunk
// write; the complete entry, including its digests, is verified by Open and by
// LatestSnapshot before any such metadata is trusted for a restart.
func decodeSnapshotEntryHead(sequence uint64, raw []byte) (regionHead, error) {
	if len(raw) < snapshotEntryHeaderSize+1+sha256.Size ||
		len(raw) > snapshotEntryHeaderSize+maxWriterBytes+MaxSnapshotBytes+sha256.Size ||
		raw[0] != snapshotEntryFormat || sequence == 0 || sequence > math.MaxInt64 {
		return regionHead{}, corruptf("invalid snapshot entry framing at sequence %d", sequence)
	}
	writerLength := int(raw[snapshotEntryWriterLengthOffset])
	if writerLength == 0 || writerLength > maxWriterBytes {
		return regionHead{}, corruptf("invalid snapshot writer length at sequence %d", sequence)
	}
	if !bytes.Equal(raw[snapshotEntryMarkerOffset:snapshotEntryHeaderSize], []byte(SnapshotFormatV1)) ||
		binary.BigEndian.Uint32(raw[snapshotEntryChunkCountOffset:]) != RegionChunks {
		return regionHead{}, corruptf("invalid snapshot entry metadata at sequence %d", sequence)
	}
	payloadStart := snapshotEntryHeaderSize + writerLength
	if payloadStart >= len(raw)-sha256.Size {
		return regionHead{}, corruptf("truncated snapshot payload at sequence %d", sequence)
	}
	epoch := binary.BigEndian.Uint64(raw[snapshotEntryEpochOffset:])
	if epoch == 0 || epoch > math.MaxInt64 {
		return regionHead{}, corruptf("invalid snapshot epoch at sequence %d", sequence)
	}
	return regionHead{Epoch: epoch, Writer: string(raw[snapshotEntryHeaderSize:payloadStart])}, nil
}

// The payload returned here aliases the transaction's page. Only callers that
// leave the transaction need a copy.
func decodeSnapshotEntry(instance [16]byte, id region.ID, sequence uint64, raw []byte) (Snapshot, error) {
	if len(raw) < snapshotEntryHeaderSize+1+sha256.Size ||
		len(raw) > snapshotEntryHeaderSize+maxWriterBytes+MaxSnapshotBytes+sha256.Size ||
		raw[0] != snapshotEntryFormat || sequence == 0 || sequence > math.MaxInt64 {
		return Snapshot{}, corruptf("invalid snapshot entry framing at sequence %d", sequence)
	}
	writerLength := int(raw[snapshotEntryWriterLengthOffset])
	if writerLength == 0 || writerLength > maxWriterBytes {
		return Snapshot{}, corruptf("invalid snapshot writer length at sequence %d", sequence)
	}
	if !bytes.Equal(raw[snapshotEntryMarkerOffset:snapshotEntryHeaderSize], []byte(SnapshotFormatV1)) {
		return Snapshot{}, corruptf("invalid snapshot format marker at sequence %d", sequence)
	}
	payloadStart := snapshotEntryHeaderSize + writerLength
	payloadEnd := len(raw) - sha256.Size
	if payloadStart >= payloadEnd {
		return Snapshot{}, corruptf("truncated snapshot payload at sequence %d", sequence)
	}
	if !hasDigest(instance, snapshotEntryDomain, encodeEntryKey(encodeRegionKey(id), sequence), raw) {
		return Snapshot{}, corruptf("snapshot entry checksum mismatch or truncated payload at sequence %d", sequence)
	}
	write := SnapshotWrite{
		Region:           id,
		Writer:           string(raw[snapshotEntryHeaderSize:payloadStart]),
		Epoch:            binary.BigEndian.Uint64(raw[snapshotEntryEpochOffset:]),
		PreviousSequence: binary.BigEndian.Uint64(raw[snapshotEntryPreviousOffset:]),
		ChunkCount:       binary.BigEndian.Uint32(raw[snapshotEntryChunkCountOffset:]),
		Payload:          raw[payloadStart:payloadEnd],
	}
	copy(write.OperationID[:], raw[snapshotEntryOperationOffset:snapshotEntryChecksumOffset])
	checksum := sha256.Sum256(write.Payload)
	if !bytes.Equal(raw[snapshotEntryChecksumOffset:snapshotEntryMarkerOffset], checksum[:]) {
		return Snapshot{}, corruptf("snapshot payload checksum mismatch at sequence %d", sequence)
	}
	if err := write.Validate(); err != nil || write.PreviousSequence >= sequence {
		return Snapshot{}, corruptf("invalid committed snapshot at sequence %d", sequence)
	}
	return Snapshot{
		Write: write,
		Receipt: SnapshotReceipt{
			Region:      id,
			Writer:      write.Writer,
			Epoch:       write.Epoch,
			OperationID: write.OperationID,
			Sequence:    sequence,
			ChunkCount:  write.ChunkCount,
			Checksum:    checksum,
		},
	}, nil
}
