package pluginhost

import (
	"context"
	"fmt"
	"sync"
)

func deliveryKey(plugin, version, deliveryID string) string {
	return plugin + "|" + version + "|" + deliveryID
}

// MemoryDeliveryLedger is the W7 shared in-process exactly-once ledger. It is
// deliberately not durable: W7 lab claims at-most-once within the shared
// ledger lifetime; durable delivery storage is a later integration item.
type MemoryDeliveryLedger struct {
	mu      sync.Mutex
	records map[string]DeliveryRecord
}

func NewMemoryDeliveryLedger() *MemoryDeliveryLedger {
	return &MemoryDeliveryLedger{records: map[string]DeliveryRecord{}}
}

var _ DeliveryLedger = (*MemoryDeliveryLedger)(nil)

func (l *MemoryDeliveryLedger) Begin(ctx context.Context, rec DeliveryRecord) (DeliveryRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return DeliveryRecord{}, false, err
	}
	if rec.Key == "" || rec.Plugin == "" || rec.DeliveryID == "" {
		return DeliveryRecord{}, false, fmt.Errorf("%w: incomplete delivery record", ErrInvalidDelivery)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if existing, ok := l.records[rec.Key]; ok {
		return existing, false, nil
	}
	if rec.Status == "" {
		rec.Status = DeliveryRunning
	}
	rec.Result = ""
	rec.Error = ""
	l.records[rec.Key] = rec
	return rec, true, nil
}

func (l *MemoryDeliveryLedger) Complete(ctx context.Context, key, result string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	rec, ok := l.records[key]
	if !ok {
		return ErrLedgerUnavailable
	}
	rec.Status = DeliveryDone
	rec.Result = result
	rec.Error = ""
	l.records[key] = rec
	return nil
}

func (l *MemoryDeliveryLedger) Fail(ctx context.Context, key, errMsg string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	rec, ok := l.records[key]
	if !ok {
		return ErrLedgerUnavailable
	}
	rec.Status = DeliveryFailed
	rec.Error = errMsg
	l.records[key] = rec
	return nil
}

func (l *MemoryDeliveryLedger) Get(key string) (DeliveryRecord, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	r, ok := l.records[key]
	return r, ok
}

// FailingDeliveryLedger is a lab fault-injection wrapper (used by tests).
type FailingDeliveryLedger struct {
	DeliveryLedger
	Down bool
}

func (l *FailingDeliveryLedger) Begin(ctx context.Context, rec DeliveryRecord) (DeliveryRecord, bool, error) {
	if l.Down {
		return DeliveryRecord{}, false, ErrLedgerUnavailable
	}
	return l.DeliveryLedger.Begin(ctx, rec)
}
