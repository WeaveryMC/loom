package placementview

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Handler serves the read-only placement view and health endpoint.
type Handler struct {
	config  Config
	token   string
	maxWait time.Duration
}

// NewHandler validates the read token and long-poll bound. The projection is
// built per request from coordinator metadata and the failover unit config.
func NewHandler(config Config, token string, maxWait time.Duration) (*Handler, error) {
	if strings.TrimSpace(config.MetadataPath) == "" || strings.TrimSpace(config.FailoverConfigPath) == "" {
		return nil, errors.New("placement view requires metadata and failover config paths")
	}
	if strings.TrimSpace(token) == "" {
		return nil, errors.New("placement view requires a non-empty read token")
	}
	if maxWait <= 0 {
		maxWait = 5 * time.Second
	}
	if maxWait > 5*time.Second {
		maxWait = 5 * time.Second
	}
	return &Handler{config: config, token: token, maxWait: maxWait}, nil
}

func (handler *Handler) authorized(request *http.Request) bool {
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

// ServeHTTP implements GET /v1/placement (with optional after_revision/watch
// long-poll) and GET /v1/healthz.
func (handler *Handler) ServeHTTP(response http.ResponseWriter, request *http.Request) {
	switch request.URL.Path {
	case "/v1/healthz":
		if request.Method != http.MethodGet {
			writeError(response, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		writeJSON(response, http.StatusOK, map[string]any{"ok": true, "schema_version": 1})
	case "/v1/placement":
		if !handler.authorized(request) {
			writeError(response, http.StatusUnauthorized, "unauthorized")
			return
		}
		if request.Method != http.MethodGet {
			writeError(response, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		handler.servePlacement(response, request)
	default:
		writeError(response, http.StatusNotFound, "not found")
	}
}

func (handler *Handler) servePlacement(response http.ResponseWriter, request *http.Request) {
	waitMillis := int64(0)
	if raw := request.URL.Query().Get("wait_ms"); raw != "" {
		parsed, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || parsed < 0 || parsed > handler.maxWait.Milliseconds() {
			writeError(response, http.StatusBadRequest, "wait_ms out of range")
			return
		}
		waitMillis = parsed
	}
	afterRevision := request.URL.Query().Get("after_revision")
	view, err := Build(handler.config)
	if err != nil {
		writeError(response, http.StatusServiceUnavailable, "placement view unavailable")
		return
	}
	if waitMillis > 0 && afterRevision != "" && view.Revision == afterRevision {
		deadline := time.Now().Add(time.Duration(waitMillis) * time.Millisecond)
		for view.Revision == afterRevision && request.Context().Err() == nil {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				break
			}
			sleep := 100 * time.Millisecond
			if remaining < sleep {
				sleep = remaining
			}
			select {
			case <-request.Context().Done():
				return
			case <-time.After(sleep):
			}
			view, err = Build(handler.config)
			if err != nil {
				writeError(response, http.StatusServiceUnavailable, "placement view unavailable")
				return
			}
		}
	}
	if request.Context().Err() != nil {
		return
	}
	writeJSON(response, http.StatusOK, view)
}

var _ = context.Canceled
