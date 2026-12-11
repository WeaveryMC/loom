package checkpoint

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/WeaveryMC/loom/internal/persist"
)

// ConfirmRestored records an idempotent, one-way target receipt. The first
// confirmation verifies that the exact checkpoint payload is present and intact;
// subsequent calls return the existing receipt without re-reading the payload.
func (store *Store) ConfirmRestored(ctx context.Context, query Query) (Metadata, Receipt, error) {
	return store.confirmRestoredAt(ctx, query, time.Now().UTC())
}

// ConfirmRestoredAt preserves the source receipt timestamp on the target copy.
// Like ConfirmRestored, it only verifies the payload when creating the receipt.
func (store *Store) ConfirmRestoredAt(ctx context.Context, query Query, restoredAt time.Time) (Metadata, Receipt, error) {
	if restoredAt.IsZero() {
		return Metadata{}, Receipt{}, ErrInvalid
	}
	return store.confirmRestoredAt(ctx, query, restoredAt.UTC())
}

func (store *Store) confirmRestoredAt(ctx context.Context, query Query, restoredAt time.Time) (Metadata, Receipt, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.lock == nil {
		return Metadata{}, Receipt{}, errors.New("checkpoint store is closed")
	}
	metadata, err := store.readMetadata(ctx, query)
	if err != nil {
		return Metadata{}, Receipt{}, err
	}
	receipt, err := store.readReceipt(ctx, metadata)
	if err == nil {
		return metadata, receipt, nil
	}
	if !errors.Is(err, ErrNotConfirmed) {
		return Metadata{}, Receipt{}, err
	}
	// Only the first confirmation verifies the payload. An existing valid
	// receipt is returned even if the payload has since been removed or
	// corrupted, because the receipt records the verified restore event.
	if err := store.verifyPayload(ctx, metadata); err != nil {
		return Metadata{}, Receipt{}, err
	}
	receipt = newReceipt(metadata, restoredAt)
	if err := persist.WriteJSON(store.receiptPath(metadata.ID), receipt); err != nil {
		return Metadata{}, Receipt{}, err
	}
	return metadata, receipt, nil
}

// Status returns restore confirmation without exposing or re-reading the payload.
func (store *Store) Status(ctx context.Context, query Query) (Metadata, Receipt, error) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	if store.lock == nil {
		return Metadata{}, Receipt{}, errors.New("checkpoint store is closed")
	}
	metadata, err := store.readMetadata(ctx, query)
	if err != nil {
		return Metadata{}, Receipt{}, err
	}
	receipt, err := store.readReceipt(ctx, metadata)
	if err != nil {
		return Metadata{}, Receipt{}, err
	}
	return metadata, receipt, nil
}

// readReceipt requires a store read or write lock and validated metadata.
func (store *Store) readReceipt(ctx context.Context, metadata Metadata) (Receipt, error) {
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	var receipt Receipt
	if err := persist.ReadJSON(store.receiptPath(metadata.ID), &receipt); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Receipt{}, ErrNotConfirmed
		}
		return Receipt{}, err
	}
	if err := receipt.validate(metadata); err != nil {
		return Receipt{}, err
	}
	return receipt, nil
}

func (store *Store) receiptPath(id string) string {
	return filepath.Join(store.root, id, "receipt.json")
}
