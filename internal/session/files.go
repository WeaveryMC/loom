package session

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
)

// PlayerFiles is the W5-G2 LPSN 3-file payload carried inside the immutable
// player-session snapshot. Data (playerdata/LPSN) is required; Stats and
// Advancements are optional. Absent optional files are represented by nil/empty
// slices and are deleted on materialization. World/Respawn carry target-mapping
// metadata used by the target restore path.
type PlayerFiles struct {
	Data         []byte
	Stats        []byte
	Advancements []byte
	World        string
	Respawn      bool
}

var playerFilesMagic = []byte("LPSN3F1\n")

const (
	playerFilesVersion = 1
	flagStats          = 1 << 0
	flagAdvancements   = 1 << 1
	flagRespawn        = 1 << 2
)

// ErrUnsupportedPlayerFiles marks forbidden/unsupported player payloads (for
// example a player riding a vehicle or carrying ender pearls in the LPSN data).
var ErrUnsupportedPlayerFiles = errors.New("unsupported player files payload")

func unsupportedPlayerFilesData(data []byte) error {
	for _, marker := range [][]byte{[]byte("Riding"), []byte("ender_pearls"), []byte("EnderPearl")} {
		if bytes.Contains(data, marker) {
			return fmt.Errorf("%w: marker %q in LPSN player data", ErrUnsupportedPlayerFiles, marker)
		}
	}
	return nil
}

// EncodePlayerFiles validates and encodes the canonical LPSN3F1 envelope. The
// total envelope must fit the 16MiB player-session snapshot budget; the data
// file is required and optional files may be absent.
func EncodePlayerFiles(f PlayerFiles) ([]byte, error) {
	if len(f.Data) == 0 {
		return nil, ErrInvalidRequest
	}
	if err := unsupportedPlayerFilesData(f.Data); err != nil {
		return nil, err
	}
	if len(f.World) > 255 || (f.World != "" && !strings.Contains(f.World, ":") && !validSimpleWorld(f.World)) {
		return nil, ErrInvalidRequest
	}
	header := 8 + 1 + 1 + 4 + 4 + 4 + 1 + len(f.World)
	total := header + len(f.Data) + len(f.Stats) + len(f.Advancements)
	if total > MaxSnapshotBytes || len(f.Data) > MaxSnapshotBytes || len(f.Stats) > MaxSnapshotBytes || len(f.Advancements) > MaxSnapshotBytes {
		return nil, ErrInvalidRequest
	}
	out := make([]byte, 0, total)
	out = append(out, playerFilesMagic...)
	out = append(out, playerFilesVersion)
	flags := byte(0)
	if len(f.Stats) > 0 {
		flags |= flagStats
	}
	if len(f.Advancements) > 0 {
		flags |= flagAdvancements
	}
	if f.Respawn {
		flags |= flagRespawn
	}
	out = append(out, flags)
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(f.Data)))
	out = append(out, n[:]...)
	binary.BigEndian.PutUint32(n[:], uint32(len(f.Stats)))
	out = append(out, n[:]...)
	binary.BigEndian.PutUint32(n[:], uint32(len(f.Advancements)))
	out = append(out, n[:]...)
	out = append(out, byte(len(f.World)))
	out = append(out, f.World...)
	out = append(out, f.Data...)
	out = append(out, f.Stats...)
	out = append(out, f.Advancements...)
	return out, nil
}

func validSimpleWorld(world string) bool {
	for _, r := range world {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_' || r == '-' || r == '.' || r == '/') {
			return false
		}
	}
	return world != ""
}

// DecodePlayerFiles recognizes the LPSN3F1 envelope. It returns found=false for
// legacy/opaque snapshot bytes (which remain accepted by the public session API
// for backward compatibility). Malformed or unsupported envelopes fail closed.
func DecodePlayerFiles(b []byte) (PlayerFiles, bool, error) {
	if !bytes.HasPrefix(b, playerFilesMagic) {
		return PlayerFiles{}, false, nil
	}
	if len(b) < 8+1+1+12+1 {
		return PlayerFiles{}, true, ErrInvalidRequest
	}
	p := len(playerFilesMagic)
	if b[p] != playerFilesVersion {
		return PlayerFiles{}, true, ErrUnsupportedPlayerData
	}
	p++
	flags := b[p]
	p++
	if flags&^(flagStats|flagAdvancements|flagRespawn) != 0 {
		return PlayerFiles{}, true, ErrInvalidRequest
	}
	dl := int(binary.BigEndian.Uint32(b[p : p+4]))
	p += 4
	sl := int(binary.BigEndian.Uint32(b[p : p+4]))
	p += 4
	al := int(binary.BigEndian.Uint32(b[p : p+4]))
	p += 4
	wl := int(b[p])
	p++
	if wl > len(b)-p {
		return PlayerFiles{}, true, ErrInvalidRequest
	}
	world := string(b[p : p+wl])
	p += wl
	if dl <= 0 || dl > MaxSnapshotBytes || sl < 0 || al < 0 || dl > len(b)-p || sl > len(b)-p-dl || al != len(b)-p-dl-sl {
		return PlayerFiles{}, true, ErrInvalidRequest
	}
	if (flags&flagStats != 0) != (sl > 0) || (flags&flagAdvancements != 0) != (al > 0) {
		return PlayerFiles{}, true, ErrInvalidRequest
	}
	if len(b) > MaxSnapshotBytes {
		return PlayerFiles{}, true, ErrInvalidRequest
	}
	f := PlayerFiles{Data: bytes.Clone(b[p : p+dl]), World: world, Respawn: flags&flagRespawn != 0}
	p += dl
	if sl > 0 {
		f.Stats = bytes.Clone(b[p : p+sl])
		p += sl
	}
	if al > 0 {
		f.Advancements = bytes.Clone(b[p : p+al])
	}
	if err := unsupportedPlayerFilesData(f.Data); err != nil {
		return PlayerFiles{}, true, err
	}
	return f, true, nil
}

// ValidatePlayerFilesSnapshot validates an LPSN3F1 envelope when present and
// leaves legacy opaque snapshot bytes unchanged.
func ValidatePlayerFilesSnapshot(b []byte) error {
	_, _, err := DecodePlayerFiles(b)
	return err
}

// ApplyTargetMapping/RespawnCleanup produces the target restore view: it
// records the target world and, for a respawn, schedules removal of optional
// stats/advancements (the target materialization deletes absent optional files).
func ApplyTargetMapping(f PlayerFiles, targetWorld string, respawn bool) (PlayerFiles, error) {
	if targetWorld == "" {
		return PlayerFiles{}, ErrInvalidRequest
	}
	if len(targetWorld) > 255 {
		return PlayerFiles{}, ErrInvalidRequest
	}
	f.World = targetWorld
	f.Respawn = respawn
	if respawn {
		f.Stats = nil
		f.Advancements = nil
	}
	return f, nil
}

// MaterializePlayerFiles writes the three files under root/playerdata, root/stats
// and root/advancements. Optional absent files are deleted, so a target restore
// never leaves a stale stats/advancements file behind.
func MaterializePlayerFiles(root, playerUUID string, f PlayerFiles) error {
	if _, err := uuid.Parse(playerUUID); err != nil {
		return ErrInvalidRequest
	}
	if len(f.Data) == 0 {
		return ErrInvalidRequest
	}
	if err := unsupportedPlayerFilesData(f.Data); err != nil {
		return err
	}
	for _, d := range []string{"playerdata", "stats", "advancements"} {
		if err := os.MkdirAll(filepath.Join(root, d), 0o755); err != nil {
			return err
		}
	}
	if err := os.WriteFile(filepath.Join(root, "playerdata", playerUUID+".dat"), f.Data, 0o600); err != nil {
		return err
	}
	writeOptional := func(dir, name string, data []byte) error {
		path := filepath.Join(root, dir, playerUUID+name)
		if len(data) == 0 {
			if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
				return err
			}
			return nil
		}
		return os.WriteFile(path, data, 0o600)
	}
	if err := writeOptional("stats", ".json", f.Stats); err != nil {
		return err
	}
	return writeOptional("advancements", ".json", f.Advancements)
}
