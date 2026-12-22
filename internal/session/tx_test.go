package session

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	bolt "go.etcd.io/bbolt"
)

func TestOpenAtDBIsSameTransaction(t *testing.T) {
	dir := t.TempDir()
	db, err := bolt.Open(filepath.Join(dir, "authority.db"), 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := OpenAtDB(db)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("unit_authority"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	player := uuid.NewString()
	// A failing authority transaction must roll the session write back too.
	errInjected := errors.New("injected authority failure")
	err = db.Update(func(tx *bolt.Tx) error {
		if _, err := s.AcquireTx(tx, "node-a", player); err != nil {
			return err
		}
		if _, err := tx.CreateBucketIfNotExists([]byte("unit_authority")); err != nil {
			return err
		}
		if err := tx.Bucket([]byte("unit_authority")).Put([]byte("unit"), []byte("U1")); err != nil {
			return err
		}
		return errInjected
	})
	if !errors.Is(err, errInjected) {
		t.Fatalf("expected injected error, got %v", err)
	}
	if err := db.View(func(tx *bolt.Tx) error {
		if _, ok, err := s.GetTx(tx, player); err != nil || ok {
			t.Fatalf("session write survived rollback: ok=%v err=%v", ok, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// A successful authority transaction commits the unit marker and session together.
	var rec Record
	err = db.Update(func(tx *bolt.Tx) error {
		var err error
		rec, err = s.AcquireTx(tx, "node-a", player)
		if err != nil {
			return err
		}
		if err := tx.Bucket([]byte("unit_authority")).Put([]byte("unit"), []byte("U1")); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if rec.OwnerNodeID != "node-a" || rec.SessionEpoch != 1 {
		t.Fatalf("record: %+v", rec)
	}
	err = db.View(func(tx *bolt.Tx) error {
		got, ok, err := s.GetTx(tx, player)
		if err != nil || !ok || got.OwnerNodeID != "node-a" {
			return errors.New("session not committed")
		}
		if string(tx.Bucket([]byte("unit_authority")).Get([]byte("unit"))) != "U1" {
			return errors.New("unit marker not committed with session")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
