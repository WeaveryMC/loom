package coordinator

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
)

type Migration struct {
	FormatVersion uint64   `json:"format_version"`
	Term          uint64   `json:"term"`
	Token         string   `json:"token"`
	Source        string   `json:"source"`
	Target        string   `json:"target"`
	Activated     bool     `json:"activated"`
	Snapshot      Metadata `json:"snapshot"`
}

func (migration Migration) validate() error {
	if migration.FormatVersion != FormatVersion {
		return errors.New("unsupported migration format")
	}
	if migration.Term == 0 || migration.Term != migration.Snapshot.Term {
		return errors.New("migration term mismatch")
	}
	if migration.Source == "" || migration.Target == "" || migration.Source == migration.Target {
		return errors.New("migration source and target must be different nodes")
	}
	if len(migration.Token) < 16 {
		return errors.New("migration token is too short")
	}
	return migration.Snapshot.validate()
}

func newToken() (string, error) {
	bytes := make([]byte, 24)
	if _, err := rand.Read(bytes); err != nil {
		return "", fmt.Errorf("generate migration token: %w", err)
	}
	return hex.EncodeToString(bytes), nil
}

func WriteMigration(path string, migration Migration) error {
	if err := migration.validate(); err != nil {
		return err
	}
	return writeAtomicJSON(path, migration)
}

func ReadMigration(path string) (Migration, error) {
	file, err := os.Open(path)
	if err != nil {
		return Migration{}, err
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	var migration Migration
	if err := decoder.Decode(&migration); err != nil {
		return Migration{}, fmt.Errorf("decode migration: %w", err)
	}
	if err := migration.validate(); err != nil {
		return Migration{}, fmt.Errorf("validate migration: %w", err)
	}
	return migration, nil
}
