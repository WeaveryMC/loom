package ingress

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// HTTPHandler serves the read-only route projection and authenticated
// readiness reports. It is deliberately small; production deployment must
// still place it on a private/authenticated control plane.
type HTTPHandler struct {
	engine    *Engine
	readiness ReadinessStore
	token     string
	maxWait   time.Duration
}

// NewHTTPHandler validates the shared bearer token and wait bound.
func NewHTTPHandler(engine *Engine, readiness ReadinessStore, token string, maxWait time.Duration) (*HTTPHandler, error) {
	if engine == nil || readiness == nil {
		return nil, errors.New("route handler requires engine and readiness store")
	}
	if strings.TrimSpace(token) == "" {
		return nil, errors.New("route handler requires a non-empty bearer token")
	}
	if maxWait <= 0 {
		maxWait = time.Duration(DefaultMaxWaitMillis) * time.Millisecond
	}
	if maxWait > time.Duration(MaxRouteRequestMillis)*time.Millisecond {
		maxWait = time.Duration(MaxRouteRequestMillis) * time.Millisecond
	}
	return &HTTPHandler{engine: engine, readiness: readiness, token: token, maxWait: maxWait}, nil
}

func (handler *HTTPHandler) authorized(request *http.Request) bool {
	header := request.Header.Get("Authorization")
	expected := "Bearer " + handler.token
	if len(header) != len(expected) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(header), []byte(expected)) == 1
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
// POST /v1/readiness/{node_id}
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
		if !handler.authorized(request) {
			writeError(response, http.StatusUnauthorized, "unauthorized")
			return
		}
		handler.serveRoute(response, request)
	case strings.HasPrefix(request.URL.Path, "/v1/readiness/"):
		if !handler.authorized(request) {
			writeError(response, http.StatusUnauthorized, "unauthorized")
			return
		}
		handler.serveReadiness(response, request)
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
		writeError(response, http.StatusServiceUnavailable, "route projection unavailable")
	}
}

func (handler *HTTPHandler) serveReadiness(response http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodPost {
		writeError(response, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	nodeID := strings.TrimPrefix(request.URL.Path, "/v1/readiness/")
	if !IsNodeID(nodeID) {
		writeError(response, http.StatusBadRequest, "invalid node id")
		return
	}
	request.Body = http.MaxBytesReader(response, request.Body, 1<<20)
	decoder := json.NewDecoder(request.Body)
	decoder.DisallowUnknownFields()
	var report ReadinessReport
	if err := decoder.Decode(&report); err != nil {
		writeError(response, http.StatusBadRequest, "invalid readiness JSON")
		return
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		writeError(response, http.StatusBadRequest, "multiple JSON values")
		return
	}
	if err := NormalizeReadinessReport(nodeID, &report); err != nil {
		writeError(response, http.StatusBadRequest, err.Error())
		return
	}
	observedAt := time.Now()
	handler.readiness.Report(nodeID, report, observedAt)
	writeJSON(response, http.StatusOK, ReadinessAck{
		NodeID:           nodeID,
		ObservedAtMillis: observedAt.UnixMilli(),
		StaleMillis:      report.StaleMillis,
	})
}
