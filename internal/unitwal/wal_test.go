package unitwal

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func rec(seq uint64, op string, payload string) Record {
	return Record{Seq: seq, Type: "write", OpID: op, Payload: []byte(payload)}
}

func TestWALCommitAckCheckpointAndRecover(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, "U1", 1)
	if err != nil {
		t.Fatal(err)
	}
	if w.Manifest().CommittedSeq != 0 {
		t.Fatalf("initial committed=%d", w.Manifest().CommittedSeq)
	}
	if _, err := w.AppendAndCommit(2, []Record{rec(1, "op1", "a"), rec(2, "op2", "b")}); err != nil {
		t.Fatal(err)
	}
	if w.Manifest().CommittedSeq != 2 {
		t.Fatalf("committed=%d", w.Manifest().CommittedSeq)
	}
	replay, seq, err := w.Recover()
	if err != nil {
		t.Fatal(err)
	}
	if seq != 2 || len(replay) != 2 || replay[1].OpID != "op2" {
		t.Fatalf("replay=%v seq=%d", replay, seq)
	}
	sum, err := w.WriteCheckpoint(2, []byte("checkpoint-state"))
	if err != nil || sum == "" {
		t.Fatalf("checkpoint %v %v", sum, err)
	}
	cseq, cdata, err := w.LoadCheckpoint()
	if err != nil || cseq != 2 || string(cdata) != "checkpoint-state" {
		t.Fatalf("load checkpoint %v %q %v", cseq, cdata, err)
	}
	if _, err := w.AppendAndCommit(3, []Record{rec(3, "op3", "c")}); err != nil {
		t.Fatal(err)
	}
	replay, seq, err = w.Recover()
	if err != nil || seq != 3 || len(replay) != 3 {
		t.Fatalf("recover2 %v %d %v", replay, seq, err)
	}
}

func TestWALUncommittedTailTruncated(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, "U1", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.AppendAndCommit(1, []Record{rec(1, "op1", "a")}); err != nil {
		t.Fatal(err)
	}
	w.SetFailBeforeManifest(true)
	if _, err := w.AppendAndCommit(2, []Record{rec(2, "op2", "b")}); err == nil {
		t.Fatal("expected injected failure")
	}
	w.SetFailBeforeManifest(false)
	// The batch has a complete trailer but manifest committed_seq is still 1.
	replay, seq, err := w.Recover()
	if err != nil || seq != 1 || len(replay) != 1 {
		t.Fatalf("recover uncommitted tail: seq=%d replay=%v err=%v", seq, replay, err)
	}
	// Tail was truncated; a new committed batch 2 can now be appended.
	if _, err := w.AppendAndCommit(2, []Record{rec(2, "op2", "b2")}); err != nil {
		t.Fatalf("append after truncation: %v", err)
	}
	replay, seq, err = w.Recover()
	if err != nil || seq != 2 || len(replay) != 2 || string(replay[1].Payload) != "b2" {
		t.Fatalf("recover after retry: seq=%d replay=%v err=%v", seq, replay, err)
	}
}

func TestWALPartialTrailingBytesTruncated(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, "U1", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.AppendAndCommit(1, []Record{rec(1, "op1", "a")}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, walFile)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("B1WAL001-partial-uncommitted")); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	replay, seq, err := w.Recover()
	if err != nil || seq != 1 || len(replay) != 1 {
		t.Fatalf("partial tail: seq=%d replay=%v err=%v", seq, replay, err)
	}
	fi, _ := os.Stat(path)
	if fi.Size() == 0 {
		t.Fatal("expected committed prefix retained")
	}
}

func TestWALCorruptCommittedFailsClosed(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, "U1", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.AppendAndCommit(1, []Record{rec(1, "op1", "a")}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, walFile)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Flip a byte inside the committed batch payload/trailer region.
	idx := len(data) - 8
	data[idx] ^= 0xff
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := w.Recover(); err == nil {
		t.Fatal("expected corrupt committed WAL to fail closed")
	}
}

func TestWALRejectsNonSequentialAndMissingCheckpoint(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir, "U1", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.AppendAndCommit(2, []Record{rec(1, "op1", "a"), rec(3, "op3", "c")}); err == nil {
		t.Fatal("expected nonsequential reject")
	}
	if _, _, err := w.LoadCheckpoint(); err == nil {
		t.Fatal("expected missing checkpoint")
	}
	_ = bytes.MinRead
}
