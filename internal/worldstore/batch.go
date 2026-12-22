package worldstore

import (
	"context"
	"fmt"
	"time"

	bolt "go.etcd.io/bbolt"

	"github.com/WeaveryMC/loom/internal/committrace"
	"github.com/WeaveryMC/loom/internal/region"
)

const (
	// MaxBatchEntries bounds one atomic CommitBatch request.
	MaxBatchEntries = 64
	// MaxBatchPayloadBytes bounds the sum of payload bytes in one batch so the
	// request remains within the WorldStore chunk message envelope.
	MaxBatchPayloadBytes = MaxPayloadBytes
)

func validateBatch(regionID region.ID, writer string, epoch uint64, writes []Write) error {
	if err := validateRegionID(regionID); err != nil {
		return invalidf("batch Region: %v", err)
	}
	if err := validateWriter(writer); err != nil {
		return err
	}
	if err := validateEpoch(epoch); err != nil {
		return err
	}
	if len(writes) == 0 {
		return invalidf("batch must contain at least one write")
	}
	if len(writes) > MaxBatchEntries {
		return invalidf("batch contains %d writes; maximum is %d", len(writes), MaxBatchEntries)
	}
	seen := make(map[Chunk]struct{}, len(writes))
	operations := make(map[[16]byte]struct{}, len(writes))
	totalPayload := 0
	for i := range writes {
		write := &writes[i]
		if err := write.Validate(); err != nil {
			return fmt.Errorf("batch entry %d: %w", i, err)
		}
		if write.Chunk.Region != regionID {
			return invalidf("batch entry %d belongs to a different Region", i)
		}
		if write.Writer != writer || write.Epoch != epoch {
			return invalidf("batch entry %d writer or epoch differs from the batch", i)
		}
		if _, duplicate := seen[write.Chunk]; duplicate {
			return invalidf("batch contains duplicate chunk %d,%d type %s", write.Chunk.X, write.Chunk.Z, write.Chunk.Type)
		}
		if _, duplicate := operations[write.OperationID]; duplicate {
			return invalidf("batch contains duplicate operation ID")
		}
		seen[write.Chunk] = struct{}{}
		operations[write.OperationID] = struct{}{}
		totalPayload += len(write.Payload)
		if totalPayload > MaxBatchPayloadBytes {
			return invalidf("batch payload exceeds %d bytes", MaxBatchPayloadBytes)
		}
	}
	return nil
}

// AppendBatch commits several same-Region writes in one bbolt transaction.
// Every entry is validated and fenced exactly like Append. If any entry fails,
// no sequence is consumed and no entry is committed. Entries already present
// under the same (Region, Writer, OperationID) scope return their original
// receipt.
func (store *Store) AppendBatch(ctx context.Context, regionID region.ID, writer string, epoch uint64, writes []Write, authorize func() error) ([]Receipt, error) {
	if err := validateBatch(regionID, writer, epoch, writes); err != nil {
		return nil, err
	}
	if authorize == nil {
		return nil, invalidf("authorize callback is required")
	}
	if ctx == nil {
		return nil, invalidf("context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	trace := committrace.From(ctx)
	muStarted := time.Now()
	store.mu.RLock()
	trace.RecordSince("store_mu_wait", muStarted)
	defer store.mu.RUnlock()
	if store.closed {
		return nil, errClosed
	}

	receipts := make([]Receipt, len(writes))
	updateStarted := time.Now()
	var callbackEnded time.Time
	err := store.db.Update(func(tx *bolt.Tx) error {
		trace.RecordSince("bbolt_tx_start_wait", updateStarted)
		authorizeStarted := time.Now()
		if err := authorize(); err != nil {
			return err
		}
		trace.RecordSince("authorize", authorizeStarted)
		appendStarted := time.Now()
		for i := range writes {
			if err := ctx.Err(); err != nil {
				return err
			}
			receipt, err := store.appendTx(tx, writes[i])
			if err != nil {
				return err
			}
			receipts[i] = receipt
		}
		trace.RecordSince("append_tx", appendStarted)
		callbackEnded = time.Now()
		return nil
	})
	trace.RecordSince("bbolt_update_total", updateStarted)
	if !callbackEnded.IsZero() {
		trace.RecordSince("bbolt_commit_tail", callbackEnded)
	}
	if err != nil {
		return nil, err
	}
	return receipts, nil
}
