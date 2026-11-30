package roles

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
)

func LoadDesiredState(path string) (DesiredState, error) {
	var desired DesiredState
	if err := decodeFile(path, &desired); err != nil {
		return DesiredState{}, err
	}
	if err := desired.Validate(); err != nil {
		return DesiredState{}, fmt.Errorf("validate desired state: %w", err)
	}
	return desired, nil
}

func LoadSnapshot(path string) (Snapshot, error) {
	var snapshot Snapshot
	if err := decodeFile(path, &snapshot); err != nil {
		return Snapshot{}, err
	}
	for _, assignment := range snapshot.Assignments {
		if err := assignment.Validate(); err != nil {
			return Snapshot{}, fmt.Errorf("validate current %s: %w", assignment.Key(), err)
		}
	}
	return snapshot, nil
}

func decodeFile(path string, target any) error {
	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open %s: %w", path, err)
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return fmt.Errorf("decode %s: %w", path, err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return fmt.Errorf("decode %s: multiple JSON values are not allowed", path)
	}
	return nil
}
