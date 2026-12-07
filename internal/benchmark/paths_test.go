package benchmark

import (
	"context"
	"testing"
	"time"
)

type pathPinger struct {
	calls int
}

func (pinger *pathPinger) Ping(context.Context, string) (time.Duration, error) {
	pinger.calls++
	return 5 * time.Millisecond, nil
}

func (pinger *pathPinger) ConnectionPaths(string) ([]string, error) {
	if pinger.calls == 1 {
		return []string{"relay"}, nil
	}
	return []string{"direct"}, nil
}

func TestMeasureRecordsPathsPerAttempt(t *testing.T) {
	pinger := new(pathPinger)
	report, err := Measure(context.Background(), pinger, Options{
		Target: "synthetic-peer", Count: 2, Timeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Attempts[0].Paths) != 1 || report.Attempts[0].Paths[0] != "relay" {
		t.Fatalf("unexpected first path: %+v", report.Attempts[0])
	}
	if len(report.Attempts[1].Paths) != 1 || report.Attempts[1].Paths[0] != "direct" {
		t.Fatalf("unexpected second path: %+v", report.Attempts[1])
	}
}
