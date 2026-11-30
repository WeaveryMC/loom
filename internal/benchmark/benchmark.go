// Package benchmark provides repeatable transport measurements.
package benchmark

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"
)

// Pinger measures connectivity to a peer address.
type Pinger interface {
	Ping(ctx context.Context, peerAddress string) (time.Duration, error)
}

// PathObserver is implemented by transports that can report direct/relay paths.
type PathObserver interface {
	ConnectionPaths(peerAddress string) ([]string, error)
}

// Options controls a bounded ping run.
type Options struct {
	Target              string
	Count               int
	Interval            time.Duration
	Timeout             time.Duration
	IncludeErrorDetails bool
}

// Attempt records one ping without including the target address in the report.
type Attempt struct {
	Index     int      `json:"index"`
	Success   bool     `json:"success"`
	RTTMillis float64  `json:"rtt_ms,omitempty"`
	Error     string   `json:"error,omitempty"`
	Paths     []string `json:"connection_paths,omitempty"`
}

// Summary aggregates successful RTTs and the full-run loss rate.
type Summary struct {
	Count     int     `json:"count"`
	Succeeded int     `json:"succeeded"`
	LossRate  float64 `json:"loss_rate"`
	MinMS     float64 `json:"min_ms,omitempty"`
	MeanMS    float64 `json:"mean_ms,omitempty"`
	P50MS     float64 `json:"p50_ms,omitempty"`
	P95MS     float64 `json:"p95_ms,omitempty"`
	MaxMS     float64 `json:"max_ms,omitempty"`
	StdDevMS  float64 `json:"stddev_ms,omitempty"`
}

// Report is emitted as machine-readable JSON.
type Report struct {
	StartedAt      time.Time `json:"started_at"`
	DurationMillis float64   `json:"duration_ms"`
	Summary        Summary   `json:"summary"`
	Attempts       []Attempt `json:"attempts"`
}

// Measure runs sequential pings and returns partial results if ctx is cancelled.
func Measure(ctx context.Context, pinger Pinger, options Options) (Report, error) {
	if options.Target == "" {
		return Report{}, fmt.Errorf("target is required")
	}
	if options.Count < 1 || options.Count > 1000 {
		return Report{}, fmt.Errorf("count must be between 1 and 1000")
	}
	if options.Interval < 0 {
		return Report{}, fmt.Errorf("interval cannot be negative")
	}
	if options.Timeout <= 0 {
		return Report{}, fmt.Errorf("timeout must be positive")
	}

	started := time.Now()
	report := Report{StartedAt: started.UTC(), Attempts: make([]Attempt, 0, options.Count)}
	rtts := make([]float64, 0, options.Count)
	succeeded := 0

	for i := 0; i < options.Count; i++ {
		attempt := Attempt{Index: i + 1}
		pingCtx, cancel := context.WithTimeout(ctx, options.Timeout)
		rtt, err := pinger.Ping(pingCtx, options.Target)
		cancel()
		if err != nil {
			attempt.Error = errorCategory(err)
			if options.IncludeErrorDetails {
				attempt.Error = err.Error()
			}
		} else {
			attempt.Success = true
			attempt.RTTMillis = durationMS(rtt)
			rtts = append(rtts, attempt.RTTMillis)
			succeeded++
		}
		if observer, ok := pinger.(PathObserver); ok {
			if paths, pathErr := observer.ConnectionPaths(options.Target); pathErr == nil {
				attempt.Paths = paths
			}
		}
		report.Attempts = append(report.Attempts, attempt)

		if i+1 < options.Count && options.Interval > 0 {
			timer := time.NewTimer(options.Interval)
			select {
			case <-ctx.Done():
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				i = options.Count
			case <-timer.C:
			}
		}
		if ctx.Err() != nil {
			break
		}
	}

	report.DurationMillis = durationMS(time.Since(started))
	report.Summary = Summarize(len(report.Attempts), rtts)
	return report, nil
}

// Summarize calculates nearest-rank percentiles and population standard deviation.
func Summarize(attempts int, rtts []float64) Summary {
	summary := Summary{Count: attempts, Succeeded: len(rtts)}
	if attempts > 0 {
		summary.LossRate = float64(attempts-len(rtts)) / float64(attempts)
	}
	if len(rtts) == 0 {
		return summary
	}

	values := append([]float64(nil), rtts...)
	sort.Float64s(values)
	summary.MinMS = values[0]
	summary.MaxMS = values[len(values)-1]
	summary.P50MS = percentile(values, 0.50)
	summary.P95MS = percentile(values, 0.95)

	var sum float64
	for _, value := range values {
		sum += value
	}
	summary.MeanMS = sum / float64(len(values))

	var squared float64
	for _, value := range values {
		delta := value - summary.MeanMS
		squared += delta * delta
	}
	summary.StdDevMS = math.Sqrt(squared / float64(len(values)))
	return summary
}

func percentile(sorted []float64, percentile float64) float64 {
	index := int(math.Ceil(percentile*float64(len(sorted)))) - 1
	if index < 0 {
		index = 0
	}
	return sorted[index]
}

func durationMS(duration time.Duration) float64 {
	return float64(duration) / float64(time.Millisecond)
}

func errorCategory(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "error"
	}
}
