package w6entry

import (
	"fmt"

	authn "github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/sidecar"
	"github.com/WeaveryMC/loom/internal/unitauthority"
)

// NewUnitizedGRPCSessionAdapter is the explicit W6 mode binding to the merged
// t142 authority-backed gRPC transport (internal/sidecar.AuthorityPlayerSession).
// It only constructs the unitized adapter for ModeUnitized and never falls back
// to the legacy PlayerSessionAuthority. Legacy worlds must select the legacy
// server themselves; W6 does not expose a fallback path.
func NewUnitizedGRPCSessionAdapter(mode Mode, authority *unitauthority.Store, members *authn.Membership, authorizer sidecar.PlayerSessionAuthorizer) (*sidecar.AuthorityPlayerSession, error) {
	if mode != ModeUnitized {
		return nil, fmt.Errorf("%w: unitized gRPC adapter requires unitized mode", ErrModeMismatch)
	}
	if err := (&ModeGuard{}).ValidateFacade(mode, FacadeUnitizedGRPC); err != nil {
		return nil, err
	}
	if authority == nil || members == nil || authorizer == nil {
		return nil, fmt.Errorf("%w: authority store, membership allowlist and production authorizer are required", ErrInvalidRequest)
	}
	svc, err := sidecar.NewAuthorityPlayerSession(authority, members, authorizer)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	return svc, nil
}
