package benchmark

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

type pingFunc func(context.Context, string) (time.Duration, error)

func (function pingFunc) Ping(ctx context.Context, target string) (time.Duration, error) {
	return function(ctx, target)
}

func TestSummarize(t *testing.T) {
	summary := Summarize(4, []float64{40, 10, 30, 20})
	if summary.Count != 4 || summary.Succeeded != 4 || summary.LossRate != 0 {
		t.Fatalf("unexpected counts: %+v", summary)
	}
	if summary.MinMS != 10 || summary.MaxMS != 40 || summary.MeanMS != 25 {
		t.Fatalf("unexpected range: %+v", summary)
	}
	if summary.P50MS != 20 || summary.P95MS != 40 {
		t.Fatalf("unexpected percentiles: %+v", summary)
	}
	if math.Abs(summary.StdDevMS-11.180339) > 0.0001 {
		t.Fatalf("unexpected standard deviation: %f", summary.StdDevMS)
	}
}

func TestMeasureRecordsLoss(t *testing.T) {
	calls := 0
	pinger := pingFunc(func(context.Context, string) (time.Duration, error) {
		calls++
		if calls%2 == 0 {
			return 0, errors.New("synthetic timeout")
		}
		return 10 * time.Millisecond, nil
	})
	report, err := Measure(context.Background(), pinger, Options{
		Target: "synthetic-peer", Count: 4, Timeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if report.Summary.Count != 4 || report.Summary.Succeeded != 2 {
		t.Fatalf("unexpected summary: %+v", report.Summary)
	}
	if report.Summary.LossRate != 0.5 {
		t.Fatalf("unexpected loss rate: %f", report.Summary.LossRate)
	}
	if len(report.Attempts) != 4 || report.Attempts[1].Error == "" {
		t.Fatalf("missing failed attempt: %+v", report.Attempts)
	}
}

func TestMeasureSanitizesErrorsByDefault(t *testing.T) {
	privateError := "dial 192.0.2.10 with private-token"
	pinger := pingFunc(func(context.Context, string) (time.Duration, error) {
		return 0, errors.New(privateError)
	})
	report, err := Measure(context.Background(), pinger, Options{
		Target: "synthetic-peer", Count: 1, Timeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if report.Attempts[0].Error != "error" || strings.Contains(report.Attempts[0].Error, "private-token") {
		t.Fatalf("error was not sanitized: %+v", report.Attempts[0])
	}

	report, err = Measure(context.Background(), pinger, Options{
		Target: "synthetic-peer", Count: 1, Timeout: time.Second, IncludeErrorDetails: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if report.Attempts[0].Error != privateError {
		t.Fatalf("expected detailed error, got %+v", report.Attempts[0])
	}
}

func TestMeasureRejectsInvalidOptions(t *testing.T) {
	pinger := pingFunc(func(context.Context, string) (time.Duration, error) {
		return time.Millisecond, nil
	})
	if _, err := Measure(context.Background(), pinger, Options{Count: 1, Timeout: time.Second}); err == nil {
		t.Fatal("expected missing target error")
	}
	if _, err := Measure(context.Background(), pinger, Options{Target: "peer", Count: 0, Timeout: time.Second}); err == nil {
		t.Fatal("expected invalid count error")
	}
}
