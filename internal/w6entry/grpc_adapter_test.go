package w6entry

import (
	"errors"
	"testing"
)

func TestW6UnitizedGRPCAdapterRequiresExplicitUnitizedMode(t *testing.T) {
	if _, err := NewUnitizedGRPCSessionAdapter(ModeLegacy, nil, nil, nil); !errors.Is(err, ErrModeMismatch) {
		t.Fatalf("legacy mode must reject unitized gRPC adapter: %v", err)
	}
	if _, err := NewUnitizedGRPCSessionAdapter(Mode(""), nil, nil, nil); !errors.Is(err, ErrModeMismatch) {
		t.Fatalf("unknown mode must reject unitized gRPC adapter: %v", err)
	}
	if _, err := NewUnitizedGRPCSessionAdapter(ModeUnitized, nil, nil, nil); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("unitized adapter must require store/members: %v", err)
	}
}
