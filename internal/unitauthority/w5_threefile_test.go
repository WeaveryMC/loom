package unitauthority

import (
	"bytes"
	"context"
	"errors"
	bolt "go.etcd.io/bbolt"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/session"
)

func threeFileEnvelope(t *testing.T, dataLen, statsLen, advLen int) []byte {
	t.Helper()
	f := session.PlayerFiles{Data: bytes.Repeat([]byte{0x31}, dataLen), Stats: bytes.Repeat([]byte{0x32}, statsLen), Advancements: bytes.Repeat([]byte{0x33}, advLen), World: "minecraft:overworld"}
	b, err := session.EncodePlayerFiles(f)
	if err != nil {
		t.Fatalf("encode 3-file: %v", err)
	}
	return b
}

func TestW5ThreeFileTwoBy16MiBSingleTransactionMatrix(t *testing.T) {
	s, _, dir := openTest2(t)
	const total = 16 * 1024 * 1024
	header := 8 + 1 + 1 + 12 + 1 + len("minecraft:overworld")
	// Each player's envelope is exactly 16MiB: required LPSN data + optional stats/advancements.
	dataLen := 8 * 1024 * 1024
	statsLen := 4*1024*1024 - header/2
	advLen := total - header - dataLen - statsLen
	env1 := threeFileEnvelope(t, dataLen, statsLen, advLen)
	env2 := threeFileEnvelope(t, dataLen, statsLen, advLen)
	if len(env1) != total || len(env2) != total {
		t.Fatalf("envelope sizes %d/%d want %d", len(env1), len(env2), total)
	}
	payloads := []PlayerPayload{{UUID: Player1, Snapshot: env1, Checksum: checksumOf(env1), ExpectedSessionEpoch: 1}, {UUID: Player2, Snapshot: env2, Checksum: checksumOf(env2), ExpectedSessionEpoch: 1}}
	tf := strings.Repeat("e", 32)
	// Failure after first player's 16MiB 3-file snapshot rolls back both payloads + ledger/fences.
	s.faultAfterSession = true
	if _, err := s.PrepareUnitTransferWithPayloads("node-a", "prep-3f-rollback", tf, "U1", "node-a", "node-b", 1, 5, "seal", payloads); !errors.Is(err, ErrInjected) {
		t.Fatalf("rollback prepare err=%v", err)
	}
	s.faultAfterSession = false
	if _, err := s.GetTransfer(tf); !errors.Is(err, ErrNotFound) {
		t.Fatalf("rolled back transfer: %v", err)
	}
	if err := s.db.View(func(tx *bolt.Tx) error {
		for _, p := range []string{Player1, Player2} {
			if tx.Bucket([]byte("snapshots")).Get([]byte(p)) != nil {
				t.Fatalf("partial snapshot after rollback %s", p)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if _, err := s.PrepareUnitTransferWithPayloads("node-a", "prep-3f", tf, "U1", "node-a", "node-b", 1, 5, "seal", payloads); err != nil {
		t.Fatalf("3-file prepare: %v", err)
	}
	t.Logf("W5 2x16MiB 3-file single authority tx prepare elapsed=%s totalPayload=%d", time.Since(start), len(env1)+len(env2))
	u, _ := s.GetUnit("U1")
	if u.State != StateDraining {
		t.Fatalf("unit not draining: %+v", u)
	}
	for _, p := range []string{Player1, Player2} {
		rec := sessionOf(t, s, p)
		if rec.State != "SEALED" || rec.SnapshotSize != total {
			t.Fatalf("sealed 3-file session %s: %+v", p, rec)
		}
	}
	// Clean reopen keeps both 16MiB 3-file envelopes and target restore decodes all files.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(dir, []byte("w05-test-seed"), Options{LeaseTTL: 30 * time.Second, SafetyMargin: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	s2.SetClock(time.Now)
	if err := s2.Recover(); err != nil {
		t.Fatal(err)
	}
	svc := s2.PlayerSessions()
	ctx := context.Background()
	for i, p := range []string{Player1, Player2} {
		rec, snap, restore, err := svc.PrepareJoinWithIntent(ctx, "node-b", p, tf, 2, []string{checksumOf(env1), checksumOf(env2)}[i], true)
		if err != nil || !restore {
			t.Fatalf("prepare join %s: rec=%+v restore=%v err=%v", p, rec, restore, err)
		}
		if len(snap) != total {
			t.Fatalf("restored 3-file size %s=%d", p, len(snap))
		}
		f, found, err := session.DecodePlayerFiles(snap)
		if err != nil || !found || len(f.Data) != dataLen || len(f.Stats) != statsLen || len(f.Advancements) != advLen {
			t.Fatalf("decode restored 3-file %s: %+v found=%v err=%v", p, f, found, err)
		}
		mapped, err := session.ApplyTargetMapping(f, "minecraft:the_nether", true)
		if err != nil || mapped.Stats != nil || mapped.Advancements != nil {
			t.Fatalf("target mapping/respawn %s: %+v %v", p, mapped, err)
		}
	}
}

func TestW5ThreeFileOptionalAbsentUnsupportedAndRestore(t *testing.T) {
	s, _, _, _ := setupUnits(t)
	svc := s.PlayerSessions()
	ctx := context.Background()
	tf := strings.Repeat("7", 32)
	// Optional stats/advancements absent: only LPSN data required.
	only, err := session.EncodePlayerFiles(session.PlayerFiles{Data: []byte("lpsn-required")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Begin(ctx, "node-a", Player1, 1, "node-b", tf); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Seal(ctx, "node-a", Player1, tf, 1, only, checksumOf(only)); err != nil {
		t.Fatalf("seal data-only: %v", err)
	}
	r, snap, restore, err := svc.PrepareJoinWithIntent(ctx, "node-b", Player1, tf, 2, checksumOf(only), true)
	if err != nil || !restore || r.State != "SEALED" {
		t.Fatalf("prepare join data-only: %+v restore=%v err=%v", r, restore, err)
	}
	f, found, err := session.DecodePlayerFiles(snap)
	if err != nil || !found || len(f.Data) == 0 || f.Stats != nil || f.Advancements != nil {
		t.Fatalf("absent optional decode: %+v %v %v", f, found, err)
	}
	// Unsupported vehicle/pearls payload fails closed at the public facade Seal.
	raw := append([]byte{}, []byte("LPSN3F1\n")...)
	data := []byte("Riding: minecart")
	raw = append(raw, 1, 0, 0, 0, 0, byte(len(data)))
	raw = append(raw, data...)
	// Build a valid header using the codec-independent shape: magic/version/flags/dl/sl/al/wl/world/data
	raw = append([]byte("LPSN3F1\n"), 1, 0)
	var hdr [13]byte
	hdr[0] = 0
	hdr[1] = 0
	hdr[2] = 0
	hdr[3] = byte(len(data))
	raw = append(raw, hdr[:]...)
	raw = append(raw, data...)
	tfBad := strings.Repeat("8", 32)
	if _, err := svc.Begin(ctx, "node-a", Player2, 1, "node-b", tfBad); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Seal(ctx, "node-a", Player2, tfBad, 1, raw, checksumOf(raw)); !errors.Is(err, session.ErrUnsupportedPlayerFiles) {
		t.Fatalf("unsupported 3-file seal err=%v", err)
	}
}
