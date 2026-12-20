package worldstore

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math"
)

// WorldData entry layout. The body covered by the digest is:
//
//	format | writer length | version | epoch | previous sequence |
//	operation ID | payload checksum | writer | payload
//
// The world name, metadata name, and per-name sequence live in the entry key.
const (
	worldDataEntryFormat          = 1
	worldDataEntryWriterLenOffset = 1
	worldDataEntryVersionOffset   = 2
	worldDataEntryEpochOffset     = 10
	worldDataEntryPreviousOffset  = 18
	worldDataEntryOperationOffset = 26
	worldDataEntryChecksumOffset  = 42
	worldDataEntryHeaderSize      = 74
)

const (
	worldDataEntryDomain     = "loom/worldstore/world-data-entry/v1\x00"
	worldDataHeadDomain      = "loom/worldstore/world-data-head/v1\x00"
	worldDataOperationDomain = "loom/worldstore/world-data-operation/v1\x00"
	worldDataWorldDomain     = "loom/worldstore/world-data-world/v1\x00"
)

func encodeWorldDataWorldKey(world string) []byte {
	key := make([]byte, 2, 2+len(world))
	binary.BigEndian.PutUint16(key, uint16(len(world)))
	return append(key, world...)
}

func decodeWorldDataWorldKey(key []byte) (string, error) {
	if len(key) < 3 {
		return "", corruptf("truncated world-data world key")
	}
	worldLen := int(binary.BigEndian.Uint16(key[:2]))
	if worldLen == 0 || worldLen > maxWorldBytes || len(key) != 2+worldLen {
		return "", corruptf("invalid world-data world key")
	}
	world := string(key[2:])
	if err := validateWorldDataWorld(world); err != nil {
		return "", corruptf("invalid world in world-data key")
	}
	return world, nil
}

func encodeWorldDataKey(world, name string) []byte {
	return append(encodeWorldDataWorldKey(world), name...)
}

func decodeWorldDataKey(key []byte) (string, string, error) {
	if len(key) < 4 {
		return "", "", corruptf("truncated world-data key")
	}
	worldLen := int(binary.BigEndian.Uint16(key[:2]))
	if worldLen == 0 || worldLen > maxWorldBytes || len(key) <= 2+worldLen {
		return "", "", corruptf("invalid world-data key")
	}
	world := string(key[2 : 2+worldLen])
	name := string(key[2+worldLen:])
	if err := validateWorldDataWorld(world); err != nil {
		return "", "", corruptf("invalid world in world-data key")
	}
	if err := validateWorldDataName(name); err != nil {
		return "", "", corruptf("invalid name in world-data key")
	}
	return world, name, nil
}

func encodeWorldDataEntryKey(world, name string, sequence uint64) []byte {
	key := encodeWorldDataKey(world, name)
	return binary.BigEndian.AppendUint64(key, sequence)
}

func decodeWorldDataEntryKey(key []byte) (string, string, uint64, error) {
	if len(key) < 4+8 {
		return "", "", 0, corruptf("truncated world-data entry key")
	}
	sequence := binary.BigEndian.Uint64(key[len(key)-8:])
	if sequence == 0 || sequence > math.MaxInt64 {
		return "", "", 0, corruptf("invalid world-data entry sequence %d", sequence)
	}
	world, name, err := decodeWorldDataKey(key[:len(key)-8])
	if err != nil {
		return "", "", 0, err
	}
	return world, name, sequence, nil
}

func encodeWorldDataOperationKey(world, writer string, operation [16]byte) []byte {
	key := append(encodeWorldDataWorldKey(world), byte(len(writer)))
	key = append(key, writer...)
	return append(key, operation[:]...)
}

func encodeWorldDataOperation(instance [16]byte, key []byte, name string, sequence uint64) []byte {
	body := make([]byte, 0, 2+len(name)+8+sha256.Size)
	body = binary.BigEndian.AppendUint16(body, uint16(len(name)))
	body = append(body, name...)
	body = binary.BigEndian.AppendUint64(body, sequence)
	return withDigest(instance, worldDataOperationDomain, key, body)
}

func decodeWorldDataOperation(instance [16]byte, key, raw []byte) (string, uint64, error) {
	if len(raw) < 2+1+8+sha256.Size || !hasDigest(instance, worldDataOperationDomain, key, raw) {
		return "", 0, corruptf("world-data operation index checksum mismatch or truncation")
	}
	bodyLength := len(raw) - sha256.Size
	nameLength := int(binary.BigEndian.Uint16(raw[:2]))
	if nameLength == 0 || 2+nameLength+8 != bodyLength {
		return "", 0, corruptf("invalid world-data operation index framing")
	}
	name := string(raw[2 : 2+nameLength])
	if err := validateWorldDataName(name); err != nil {
		return "", 0, corruptf("invalid name in world-data operation index")
	}
	sequence := binary.BigEndian.Uint64(raw[2+nameLength : bodyLength])
	if sequence == 0 || sequence > math.MaxInt64 {
		return "", 0, corruptf("invalid world-data operation sequence %d", sequence)
	}
	return name, sequence, nil
}

type worldDataWorld struct {
	Version uint64
	Epoch   uint64
	Writer  string
}

func encodeWorldDataWorld(instance [16]byte, worldKey []byte, index worldDataWorld) []byte {
	body := make([]byte, 0, 17+len(index.Writer)+sha256.Size)
	body = binary.BigEndian.AppendUint64(body, index.Version)
	body = binary.BigEndian.AppendUint64(body, index.Epoch)
	body = append(body, byte(len(index.Writer)))
	body = append(body, index.Writer...)
	return withDigest(instance, worldDataWorldDomain, worldKey, body)
}

func decodeWorldDataWorld(instance [16]byte, worldKey, raw []byte) (worldDataWorld, error) {
	if len(raw) < 17+sha256.Size || !hasDigest(instance, worldDataWorldDomain, worldKey, raw) {
		return worldDataWorld{}, corruptf("world-data world index checksum mismatch or truncation")
	}
	bodyLength := len(raw) - sha256.Size
	writerLength := int(raw[16])
	if writerLength == 0 || writerLength > maxWriterBytes || 17+writerLength != bodyLength {
		return worldDataWorld{}, corruptf("invalid world-data world index framing")
	}
	index := worldDataWorld{
		Version: binary.BigEndian.Uint64(raw[:8]),
		Epoch:   binary.BigEndian.Uint64(raw[8:16]),
		Writer:  string(raw[17:bodyLength]),
	}
	if index.Version == 0 || index.Version > math.MaxInt64 || validateEpoch(index.Epoch) != nil || validateWriter(index.Writer) != nil {
		return worldDataWorld{}, corruptf("invalid world-data world index metadata")
	}
	return index, nil
}

const (
	metaWorldDataFeatureKey     = "world-data-feature"
	metaWorldDataManifestPrefix = "world-data-manifest\x00"
	worldDataFeatureFormat      = 1
	worldDataFeatureDomain      = "loom/worldstore/world-data-feature/v1\x00"
	worldDataManifestDomain     = "loom/worldstore/world-data-manifest/v1\x00"
)

type worldDataFeature struct {
	Format     uint64
	EntryCount uint64
	WorldCount uint64
}

type worldDataManifest struct {
	Version    uint64
	EntryCount uint64
	NameCount  uint64
}

func worldDataManifestKey(world string) []byte {
	key := make([]byte, 0, len(metaWorldDataManifestPrefix)+len(world))
	key = append(key, metaWorldDataManifestPrefix...)
	return append(key, world...)
}

func decodeWorldDataManifestKey(key []byte) (string, error) {
	if !bytes.HasPrefix(key, []byte(metaWorldDataManifestPrefix)) {
		return "", corruptf("invalid world-data manifest key")
	}
	world := string(key[len(metaWorldDataManifestPrefix):])
	if err := validateWorldDataWorld(world); err != nil {
		return "", corruptf("invalid world in world-data manifest key")
	}
	return world, nil
}

func encodeWorldDataFeature(instance [16]byte, feature worldDataFeature) []byte {
	body := make([]byte, 0, 24+sha256.Size)
	body = binary.BigEndian.AppendUint64(body, feature.Format)
	body = binary.BigEndian.AppendUint64(body, feature.EntryCount)
	body = binary.BigEndian.AppendUint64(body, feature.WorldCount)
	return withDigest(instance, worldDataFeatureDomain, []byte(metaWorldDataFeatureKey), body)
}

func decodeWorldDataFeature(instance [16]byte, raw []byte) (worldDataFeature, error) {
	if len(raw) != 24+sha256.Size || !hasDigest(instance, worldDataFeatureDomain, []byte(metaWorldDataFeatureKey), raw) {
		return worldDataFeature{}, corruptf("world-data feature marker checksum mismatch or truncation")
	}
	feature := worldDataFeature{
		Format:     binary.BigEndian.Uint64(raw[:8]),
		EntryCount: binary.BigEndian.Uint64(raw[8:16]),
		WorldCount: binary.BigEndian.Uint64(raw[16:24]),
	}
	if feature.Format != worldDataFeatureFormat || feature.EntryCount > math.MaxInt64 ||
		feature.WorldCount > math.MaxInt64 || feature.WorldCount > feature.EntryCount {
		return worldDataFeature{}, corruptf("invalid world-data feature marker")
	}
	return feature, nil
}

func encodeWorldDataManifest(instance [16]byte, key []byte, manifest worldDataManifest) []byte {
	body := make([]byte, 0, 24+sha256.Size)
	body = binary.BigEndian.AppendUint64(body, manifest.Version)
	body = binary.BigEndian.AppendUint64(body, manifest.EntryCount)
	body = binary.BigEndian.AppendUint64(body, manifest.NameCount)
	return withDigest(instance, worldDataManifestDomain, key, body)
}

func decodeWorldDataManifest(instance [16]byte, key, raw []byte) (worldDataManifest, error) {
	if len(raw) != 24+sha256.Size || !hasDigest(instance, worldDataManifestDomain, key, raw) {
		return worldDataManifest{}, corruptf("world-data manifest checksum mismatch or truncation")
	}
	manifest := worldDataManifest{
		Version:    binary.BigEndian.Uint64(raw[:8]),
		EntryCount: binary.BigEndian.Uint64(raw[8:16]),
		NameCount:  binary.BigEndian.Uint64(raw[16:24]),
	}
	if manifest.Version == 0 || manifest.Version > math.MaxInt64 || manifest.EntryCount == 0 ||
		manifest.EntryCount > math.MaxInt64 || manifest.NameCount == 0 || manifest.NameCount > manifest.EntryCount {
		return worldDataManifest{}, corruptf("invalid world-data manifest")
	}
	return manifest, nil
}

func encodeWorldDataEntry(instance [16]byte, entry WorldData) ([]byte, error) {
	write := entry.Write
	receipt := entry.Receipt
	body := make([]byte, 0, worldDataEntryHeaderSize+len(write.Writer)+len(write.Payload)+sha256.Size)
	body = append(body, worldDataEntryFormat, byte(len(write.Writer)))
	body = binary.BigEndian.AppendUint64(body, receipt.Version)
	body = binary.BigEndian.AppendUint64(body, write.Epoch)
	body = binary.BigEndian.AppendUint64(body, write.PreviousSequence)
	body = append(body, write.OperationID[:]...)
	body = append(body, receipt.Checksum[:]...)
	body = append(body, write.Writer...)
	body = append(body, write.Payload...)
	key := encodeWorldDataEntryKey(write.World, write.Name, receipt.Sequence)
	return withDigest(instance, worldDataEntryDomain, key, body), nil
}

// The payload returned here aliases the transaction's page. Only callers that
// leave the transaction need a copy.
func decodeWorldDataEntry(instance [16]byte, world, name string, sequence uint64, raw []byte) (WorldData, error) {
	if len(raw) < worldDataEntryHeaderSize+1+sha256.Size ||
		len(raw) > worldDataEntryHeaderSize+maxWriterBytes+MaxWorldDataBytes+sha256.Size ||
		raw[0] != worldDataEntryFormat || sequence == 0 || sequence > math.MaxInt64 {
		return WorldData{}, corruptf("invalid world-data entry framing at sequence %d", sequence)
	}
	writerLength := int(raw[worldDataEntryWriterLenOffset])
	if writerLength == 0 || writerLength > maxWriterBytes {
		return WorldData{}, corruptf("invalid world-data writer length at sequence %d", sequence)
	}
	key := encodeWorldDataEntryKey(world, name, sequence)
	if !hasDigest(instance, worldDataEntryDomain, key, raw) {
		return WorldData{}, corruptf("world-data entry checksum mismatch or truncated payload at sequence %d", sequence)
	}
	payloadStart := worldDataEntryHeaderSize + writerLength
	payloadEnd := len(raw) - sha256.Size
	if payloadStart >= payloadEnd {
		return WorldData{}, corruptf("truncated world-data payload at sequence %d", sequence)
	}
	version := binary.BigEndian.Uint64(raw[worldDataEntryVersionOffset:])
	if version == 0 || version > math.MaxInt64 {
		return WorldData{}, corruptf("invalid world-data version %d at sequence %d", version, sequence)
	}
	operation := [16]byte{}
	copy(operation[:], raw[worldDataEntryOperationOffset:worldDataEntryChecksumOffset])
	write := WorldDataWrite{
		World:            world,
		Name:             name,
		Writer:           string(raw[worldDataEntryHeaderSize:payloadStart]),
		Epoch:            binary.BigEndian.Uint64(raw[worldDataEntryEpochOffset:]),
		OperationID:      operation,
		PreviousSequence: binary.BigEndian.Uint64(raw[worldDataEntryPreviousOffset:]),
		Payload:          raw[payloadStart:payloadEnd],
	}
	if err := write.Validate(); err != nil || write.PreviousSequence >= sequence {
		return WorldData{}, corruptf("invalid committed world-data write at sequence %d", sequence)
	}
	checksum := sha256.Sum256(write.Payload)
	if !bytes.Equal(raw[worldDataEntryChecksumOffset:worldDataEntryHeaderSize], checksum[:]) {
		return WorldData{}, corruptf("world-data payload checksum mismatch at sequence %d", sequence)
	}
	return WorldData{
		Write: write,
		Receipt: WorldDataReceipt{
			World: world, Name: name, Writer: write.Writer, Epoch: write.Epoch,
			OperationID: write.OperationID, Sequence: sequence, Version: version, Checksum: checksum,
		},
	}, nil
}
