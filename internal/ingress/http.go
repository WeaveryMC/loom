package ingress

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// HTTPHandler serves the read-only route projection and per-node authenticated
// readiness reports. It is deliberately small; production deployment must
// still place it on a private/authenticated control plane.
type HTTPHandler struct {
	engine     *Engine
	readiness  ReadinessStore
	routeToken string
	nodeTokens map[string]string
	maxWait    time.Duration
}

// NewHTTPHandler validates the read-only route token, per-node readiness
// credentials and the maximum long-poll wait. nodeTokens binds each Loom node
// id to a distinct credential; there is no shared write credential.
func NewHTTPHandler(engine *Engine, readiness ReadinessStore, routeToken string,
	nodeTokens map[string]string, maxWait time.Duration) (*HTTPHandler, error) {
	if engine == nil || readiness == nil {
		return nil, errors.New("route handler requires engine and readiness store")
	}
	if strings.TrimSpace(routeToken) == "" {
		return nil, errors.New("route handler requires a non-empty route token")
	}
	if len(nodeTokens) == 0 {
		return nil, errors.New("route handler requires at least one per-node readiness token")
	}
	tokens := make(map[string]string, len(nodeTokens))
	for nodeID, token := range nodeTokens {
		if !IsNodeID(nodeID) {
			return nil, errors.New("route handler has an invalid readiness node id")
		}
		if strings.TrimSpace(token) == "" {
			return nil, errors.New("route handler has an empty readiness token")
		}
		tokens[nodeID] = token
	}
	if maxWait <= 0 {
		maxWait = time.Duration(DefaultMaxWaitMillis) * time.Millisecond
	}
	if maxWait > time.Duration(MaxRouteRequestMillis)*time.Millisecond {
		maxWait = time.Duration(MaxRouteRequestMillis) * time.Millisecond
	}
	return &HTTPHandler{engine: engine, readiness: readiness, routeToken: routeToken,
		nodeTokens: tokens, maxWait: maxWait}, nil
}

func bearerMatches(request *http.Request, expected string) bool {
	header := request.Header.Get("Authorization")
	value := "Bearer " + expected
	if len(header) != len(value) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(header), []byte(value)) == 1
}

func (handler *HTTPHandler) authorizedRoute(request *http.Request) bool {
	return bearerMatches(request, handler.routeToken)
}

func (handler *HTTPHandler) authorizedNode(request *http.Request, nodeID string) bool {
	token, exists := handler.nodeTokens[nodeID]
	if !exists || token == "" {
		return false
	}
	return bearerMatches(request, token)
}

func writeJSON(response http.ResponseWriter, status int, value any) {
	response.Header().Set("Content-Type", "application/json; charset=utf-8")
	response.Header().Set("Cache-Control", "no-store")
	response.Header().Set("X-Content-Type-Options", "nosniff")
	response.WriteHeader(status)
	encoder := json.NewEncoder(response)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(value)
}

func writeError(response http.ResponseWriter, status int, message string) {
	writeJSON(response, status, map[string]string{"error": message})
}

// ServeHTTP implements the control-plane endpoints:
// GET /v1/routes/{player_uuid}?exclude_node=...&wait_ms=...
// POST /v1/readiness/{node_id} (per-node credential)
// GET /v1/healthz
func (handler *HTTPHandler) ServeHTTP(response http.ResponseWriter, request *http.Request) {
	switch {
	case request.URL.Path == "/v1/healthz":
		if request.Method != http.MethodGet {
			writeError(response, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		writeJSON(response, http.StatusOK, map[string]any{"ok": true, "schema_version": SchemaVersion})
	case strings.HasPrefix(request.URL.Path, "/v1/routes/"):
		if !handler.authorizedRoute(request) {
			writeError(response, http.StatusUnauthorized, "unauthorized")
			return
		}
		handler.serveRoute(response, request)
	case strings.HasPrefix(request.URL.Path, "/v1/readiness/"):
		nodeID := strings.TrimPrefix(request.URL.Path, "/v1/readiness/")
		if !IsNodeID(nodeID) {
			writeError(response, http.StatusBadRequest, "invalid node id")
			return
		}
		if !handler.authorizedNode(request, nodeID) {
			writeError(response, http.StatusUnauthorized, "unauthorized")
			return
		}
		handler.serveReadiness(response, request, nodeID)
	default:
		writeError(response, http.StatusNotFound, "not found")
	}
}

func (handler *HTTPHandler) serveRoute(response http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		writeError(response, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	playerUUID := strings.TrimPrefix(request.URL.Path, "/v1/routes/")
	if playerUUID == "" || strings.Contains(playerUUID, "/") {
		writeError(response, http.StatusNotFound, "not found")
		return
	}
	excludeNode := request.URL.Query().Get("exclude_node")
	if excludeNode != "" && !IsNodeID(excludeNode) {
		writeError(response, http.StatusBadRequest, "invalid exclude_node")
		return
	}
	waitMillis := int64(0)
	if raw := request.URL.Query().Get("wait_ms"); raw != "" {
		parsed, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || parsed < 0 || parsed > handler.maxWait.Milliseconds() {
			writeError(response, http.StatusBadRequest, "wait_ms out of range")
			return
		}
		waitMillis = parsed
	}
	route, err := handler.engine.Route(request.Context(), playerUUID, excludeNode)
	if err != nil {
		handler.routeError(response, err)
		return
	}
	if !route.Ready && waitMillis > 0 {
		deadline := time.Now().Add(time.Duration(waitMillis) * time.Millisecond)
		for !route.Ready {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				break
			}
			if !handler.readiness.Wait(request.Context(), remaining) {
				break
			}
			route, err = handler.engine.Route(request.Context(), playerUUID, excludeNode)
			if err != nil {
				handler.routeError(response, err)
				return
			}
		}
		if !route.Ready && request.Context().Err() == nil {
			route, err = handler.engine.Route(request.Context(), playerUUID, excludeNode)
			if err != nil {
				handler.routeError(response, err)
				return
			}
		}
	}
	if request.Context().Err() != nil {
		return
	}
	writeJSON(response, http.StatusOK, route)
}

func (handler *HTTPHandler) routeError(response http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrInvalidPlayerUUID), errors.Is(err, ErrInvalidNodeID):
		writeError(response, http.StatusBadRequest, err.Error())
	case errors.Is(err, context.Canceled):
		return
	default:
		log.Printf("LOOM_INGRESS_ROUTE_ERROR error=%v", err)
		writeError(response, http.StatusServiceUnavailable, "route projection unavailable")
	}
}

func (handler *HTTPHandler) serveReadiness(response http.ResponseWriter, request *http.Request, nodeID string) {
	if request.Method != http.MethodPost {
		writeError(response, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	// Any malformed authenticated report invalidates the node's previous
	// projection, so a broken standby/agent can never leave an older ready
	// report active until TTL expiration.
	invalidate := func() {
		handler.readiness.Invalidate(nodeID)
	}
	request.Body = http.MaxBytesReader(response, request.Body, 1<<20)
	decoder := json.NewDecoder(request.Body)
	decoder.DisallowUnknownFields()
	var report ReadinessReport
	if err := decoder.Decode(&report); err != nil {
		invalidate()
		writeError(response, http.StatusBadRequest, "invalid readiness JSON")
		return
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		invalidate()
		writeError(response, http.StatusBadRequest, "multiple JSON values")
		return
	}
	if err := NormalizeReadinessReport(nodeID, &report); err != nil {
		invalidate()
		writeError(response, http.StatusBadRequest, err.Error())
		return
	}
	observedAt := time.Now()
	handler.readiness.Report(nodeID, report, observedAt)
	writeJSON(response, http.StatusOK, ReadinessAck{
		SchemaVersion:    ReadinessSchemaVersion,
		NodeID:           nodeID,
		ObservedAtMillis: observedAt.UnixMilli(),
		StaleMillis:      report.StaleMillis,
		Sequence:         report.Sequence,
	})
}
