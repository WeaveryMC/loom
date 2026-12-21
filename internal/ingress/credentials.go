package ingress

import (
	"errors"
	"fmt"
	"strings"
)

// ValidateTokenSeparation enforces that the read-only route token, every
// per-node readiness token and (when supplied by the caller) the placement
// view/player projection read tokens are all non-empty and pairwise distinct.
// A credential value is never included in an error message.
func ValidateTokenSeparation(routeToken string, nodeTokens map[string]string, otherTokens ...string) error {
	if strings.TrimSpace(routeToken) == "" {
		return errors.New("route token is required")
	}
	if len(nodeTokens) == 0 {
		return errors.New("at least one per-node readiness token is required")
	}
	seen := map[string]string{routeToken: "the route token"}
	for nodeID, token := range nodeTokens {
		if !IsNodeID(nodeID) {
			return errors.New("invalid readiness node id")
		}
		if strings.TrimSpace(token) == "" {
			return fmt.Errorf("readiness token for node %s is empty", nodeID)
		}
		if previous, exists := seen[token]; exists {
			return fmt.Errorf("credential reuse between %s and node %s is not allowed", previous, nodeID)
		}
		seen[token] = "the readiness token for node " + nodeID
	}
	for index, token := range otherTokens {
		if strings.TrimSpace(token) == "" {
			return fmt.Errorf("read token %d is empty", index+1)
		}
		if previous, exists := seen[token]; exists {
			return fmt.Errorf("credential reuse between %s and read token %d is not allowed", previous, index+1)
		}
		seen[token] = fmt.Sprintf("read token %d", index+1)
	}
	return nil
}
