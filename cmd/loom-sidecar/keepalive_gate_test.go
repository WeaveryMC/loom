package main

import (
	"testing"

	"github.com/WeaveryMC/loom/internal/authority"
)

func TestAuthorityKeepaliveIsOptInForCoordinatorFirstRollout(t *testing.T) {
	tracker := authority.NewPathTracker()
	if got := len(authorityConnectionOptions(tracker, false)); got != 2 {
		t.Fatalf("keepalive-disabled options = %d, want path tracker + backoff only", got)
	}
	if got := len(authorityConnectionOptions(tracker, true)); got != 3 {
		t.Fatalf("keepalive-enabled options = %d, want path tracker + backoff + keepalive", got)
	}
}
