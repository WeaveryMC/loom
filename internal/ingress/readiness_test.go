package ingress

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestNormalizeReadinessReportRequiresSchemaAndExplicitFields(t *testing.T) {
	valid := baseReadinessReport()
	if err := NormalizeReadinessReport("node-b", &valid); err != nil {
		t.Fatalf("valid non-standby report rejected: %v", err)
	}
	standby := baseReadinessReport()
	standby.StandbyEnabled = boolPointer(true)
	standby.StandbyState = StandbyStateWaiting
	standby.StandbyActivated = boolPointer(true)
	if err := NormalizeReadinessReport("node-b", &standby); err != nil {
		t.Fatalf("valid standby waiting report rejected: %v", err)
	}
	tests := []struct {
		name   string
		mutate func(*ReadinessReport)
	}{
		{"missing-schema", func(report *ReadinessReport) { report.SchemaVersion = 0 }},
		{"old-schema", func(report *ReadinessReport) { report.SchemaVersion = 1 }},
		{"missing-active", func(report *ReadinessReport) { report.Active = nil }},
		{"missing-standby-enabled", func(report *ReadinessReport) { report.StandbyEnabled = nil }},
		{"missing-healthy", func(report *ReadinessReport) { report.Healthy = nil }},
		{"missing-server-ready", func(report *ReadinessReport) { report.ServerReady = nil }},
		{"missing-admission", func(report *ReadinessReport) { report.GameplayAdmissionDone = nil }},
		{"missing-worldstore-online", func(report *ReadinessReport) { report.WorldStoreOnlineReady = nil }},
		{"missing-world-data", func(report *ReadinessReport) { report.WorldDataReady = nil }},
		{"missing-stale", func(report *ReadinessReport) { report.StaleMillis = 0 }},
		{"standby-missing-activated", func(report *ReadinessReport) {
			report.StandbyEnabled = boolPointer(true)
			report.StandbyState = StandbyStateWaiting
			report.StandbyActivated = nil
		}},
		{"standby-unknown-state", func(report *ReadinessReport) {
			report.StandbyEnabled = boolPointer(true)
			report.StandbyState = "mystery"
			report.StandbyActivated = boolPointer(true)
		}},
		{"standby-missing-state", func(report *ReadinessReport) {
			report.StandbyEnabled = boolPointer(true)
			report.StandbyState = ""
			report.StandbyActivated = boolPointer(true)
		}},
		{"activated-without-enabled", func(report *ReadinessReport) {
			report.StandbyEnabled = boolPointer(false)
			report.StandbyActivated = boolPointer(true)
		}},
		{"state-without-enabled", func(report *ReadinessReport) {
			report.StandbyEnabled = boolPointer(false)
			report.StandbyState = StandbyStateReady
		}},
		{"duplicate-region", func(report *ReadinessReport) {
			report.Regions = append(report.Regions, report.Regions[0])
		}},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			report := baseReadinessReport()
			testCase.mutate(&report)
			if err := NormalizeReadinessReport("node-b", &report); err == nil {
				t.Fatalf("expected error for %s", testCase.name)
			}
		})
	}
}

func TestMemoryReadinessInvalidateAndSnapshotSemantics(t *testing.T) {
	store := NewMemoryReadiness()
	now := time.Unix(1700000000, 0)
	report := baseReadinessReport()
	store.Report("node-b", report, now)
	snapshot, observedAt, found := store.Snapshot("node-b", now.Add(20*time.Second))
	if !found || !observedAt.Equal(now) || snapshot.SchemaVersion != ReadinessSchemaVersion {
		t.Fatalf("unexpected snapshot: found=%v observed=%v report=%+v", found, observedAt, snapshot)
	}
	// Staleness is evaluated by the engine; Snapshot still returns found=true.
	if snapshot.StaleMillis != 15000 {
		t.Fatalf("unexpected stale window: %d", snapshot.StaleMillis)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	woke := make(chan bool, 1)
	go func() { woke <- store.Wait(ctx, 500*time.Millisecond) }()
	time.Sleep(20 * time.Millisecond)
	store.Invalidate("node-b")
	if !<-woke {
		t.Fatal("expected Invalidate to wake waiters")
	}
	if _, _, found := store.Snapshot("node-b", now); found {
		t.Fatal("invalidated node must not have a snapshot")
	}
	store.Report("node-b", report, now)
	if _, _, found := store.Snapshot("node-b", now); !found {
		t.Fatal("new report should replace invalidation")
	}
}

func TestNormalizeValidStandbyReady(t *testing.T) {
	for _, state := range []string{StandbyStateWaiting, StandbyStateActivated, StandbyStateReady, StandbyStateFailed} {
		report := baseReadinessReport()
		report.StandbyEnabled = boolPointer(true)
		report.StandbyState = state
		report.StandbyActivated = boolPointer(state == StandbyStateReady)
		if err := NormalizeReadinessReport("node-b", &report); err != nil {
			t.Fatalf("state %s rejected: %v", state, err)
		}
	}
}

func TestNormalizeReadinessErrorsWrapSentinel(t *testing.T) {
	report := baseReadinessReport()
	report.Active = nil
	if err := NormalizeReadinessReport("node-b", &report); !errors.Is(err, ErrInvalidReadinessReport) {
		t.Fatalf("expected ErrInvalidReadinessReport, got %v", err)
	}
}
