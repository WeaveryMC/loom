package sidecar

import "testing"

func TestShouldRebuildWorldStorePath(t *testing.T) {
	tests := []struct {
		name    string
		current string
		paths   []string
		want    bool
	}{
		{"direct current", "direct", []string{"direct", "relay"}, false},
		{"relay current direct available", "relay", []string{"direct", "relay"}, true},
		{"unknown current direct available", "unknown", []string{"direct"}, true},
		{"relay only", "relay", []string{"relay"}, false},
		{"no paths", "relay", nil, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := shouldRebuildWorldStorePath(test.current, test.paths); got != test.want {
				t.Fatalf("shouldRebuildWorldStorePath(%q, %v) = %v, want %v", test.current, test.paths, got, test.want)
			}
		})
	}
}
