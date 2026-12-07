package region

import (
	"errors"

	"github.com/WeaveryMC/loom/internal/persist"
)

type Transfer struct {
	FormatVersion uint64   `json:"format_version"`
	Epoch         uint64   `json:"epoch"`
	Source        string   `json:"source"`
	Target        string   `json:"target"`
	Activated     bool     `json:"activated"`
	Snapshot      Snapshot `json:"snapshot"`
}

// Validate checks transfer consistency and the embedded snapshot checksum.
func (transfer Transfer) Validate() error {
	return transfer.validate()
}

func (transfer Transfer) validate() error {
	if transfer.FormatVersion != FormatVersion {
		return errors.New("unsupported transfer format")
	}
	if transfer.Epoch == 0 || transfer.Epoch != transfer.Snapshot.Epoch {
		return errors.New("transfer epoch mismatch")
	}
	if transfer.Source == "" || transfer.Target == "" || transfer.Source == transfer.Target {
		return errors.New("transfer source and target must be different")
	}
	if err := transfer.Snapshot.validate(); err != nil {
		return err
	}
	if transfer.Snapshot.State != Standby {
		return errors.New("transfer snapshot must be standby")
	}
	return nil
}

func WriteTransfer(path string, transfer Transfer) error {
	if err := transfer.validate(); err != nil {
		return err
	}
	return persist.WriteJSON(path, transfer)
}

func ReadTransfer(path string) (Transfer, error) {
	var transfer Transfer
	if err := persist.ReadJSON(path, &transfer); err != nil {
		return Transfer{}, err
	}
	if err := transfer.validate(); err != nil {
		return Transfer{}, err
	}
	return transfer, nil
}
