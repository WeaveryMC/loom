package ingress

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	testRouteToken = "route-token-1"
	testNodeAToken = "node-a-token-1"
	testNodeBToken = "node-b-token-1"
)

type waitNotifyingReadiness struct {
	*MemoryReadiness
	once        sync.Once
	waitStarted chan struct{}
}

func (store *waitNotifyingReadiness) Wait(ctx context.Context, timeout time.Duration) bool {
	store.once.Do(func() { close(store.waitStarted) })
	return store.MemoryReadiness.Wait(ctx, timeout)
}

func testNodeTokens() map[string]string {
	return map[string]string{"node-a": testNodeAToken, "node-b": testNodeBToken}
}

func newHTTPTestServer(t *testing.T, withReadiness bool) (*httptest.Server, *waitNotifyingReadiness) {
	t.Helper()
	readiness := &waitNotifyingReadiness{MemoryReadiness: NewMemoryReadiness(), waitStarted: make(chan struct{})}
	if withReadiness {
		readiness.Report("node-b", baseReadinessReport(), time.Now())
	}
	now := time.Now()
	engine := NewEngine(fakePlacementSource{view: baseView(now)}, fakePlayerData{testUUID: baseQuery()}, readiness)
	handler, err := NewHTTPHandler(engine, readiness, testRouteToken, testNodeTokens(), 2*time.Second)
	if err != nil {
		t.Fatalf("NewHTTPHandler: %v", err)
	}
	return httptest.NewServer(handler), readiness
}

func doRequest(t *testing.T, server *httptest.Server, method, path, token, body string) (*http.Response, []byte) {
	t.Helper()
	request, err := http.NewRequest(method, server.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("request %s %s: %v", method, path, err)
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return response, payload
}

func readinessJSON(t *testing.T, report ReadinessReport) string {
	t.Helper()
	payload, err := json.Marshal(report)
	if err != nil {
		t.Fatalf("marshal readiness: %v", err)
	}
	return string(payload)
}

func TestHTTPAuthPerNodeAndHealth(t *testing.T) {
	server, _ := newHTTPTestServer(t, true)
	defer server.Close()
	response, _ := doRequest(t, server, http.MethodGet, "/v1/healthz", "", "")
	if response.StatusCode != http.StatusOK {
		t.Fatalf("healthz status = %d", response.StatusCode)
	}
	response, _ = doRequest(t, server, http.MethodGet, "/v1/routes/"+testUUID, "", "")
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthorized route status = %d", response.StatusCode)
	}
	// A readiness node token must not authorize route reads.
	response, _ = doRequest(t, server, http.MethodGet, "/v1/routes/"+testUUID, testNodeBToken, "")
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("node token on route status = %d", response.StatusCode)
	}
	response, payload := doRequest(t, server, http.MethodGet, "/v1/routes/"+testUUID+"?exclude_node=node-a", testRouteToken, "")
	if response.StatusCode != http.StatusOK {
		t.Fatalf("authorized route status = %d body=%s", response.StatusCode, payload)
	}
	if response.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("Cache-Control = %q", response.Header.Get("Cache-Control"))
	}
	var route RouteResponse
	if err := json.Unmarshal(payload, &route); err != nil {
		t.Fatalf("decode route: %v", err)
	}
	if route.SchemaVersion != 2 || !route.Ready || route.TargetNodeID != "node-b" {
		t.Fatalf("unexpected route: %+v", route)
	}
	body := readinessJSON(t, baseReadinessReport())
	// Route token must not authorize readiness writes.
	response, _ = doRequest(t, server, http.MethodPost, "/v1/readiness/node-b", testRouteToken, body)
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("route token on readiness status = %d", response.StatusCode)
	}
	// Node-a credential must not write node-b readiness.
	response, _ = doRequest(t, server, http.MethodPost, "/v1/readiness/node-b", testNodeAToken, body)
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("node-a token on node-b status = %d", response.StatusCode)
	}
	response, _ = doRequest(t, server, http.MethodPost, "/v1/readiness/node-b", "", body)
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("missing readiness token status = %d", response.StatusCode)
	}
	response, payload = doRequest(t, server, http.MethodPost, "/v1/readiness/node-b", testNodeBToken, body)
	if response.StatusCode != http.StatusOK {
		t.Fatalf("node-b readiness status = %d body=%s", response.StatusCode, payload)
	}
	var ack ReadinessAck
	if err := json.Unmarshal(payload, &ack); err != nil || ack.SchemaVersion != 2 || ack.NodeID != "node-b" {
		t.Fatalf("unexpected ack: %s err=%v", payload, err)
	}
}

func TestHTTPReadinessWaitWakesOnReport(t *testing.T) {
	server, readiness := newHTTPTestServer(t, false)
	defer server.Close()
	type result struct {
		status int
		route  RouteResponse
		err    error
	}
	resultCh := make(chan result, 1)
	go func() {
		request, _ := http.NewRequest(http.MethodGet, server.URL+"/v1/routes/"+testUUID+"?exclude_node=node-a&wait_ms=2000", nil)
		request.Header.Set("Authorization", "Bearer "+testRouteToken)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			resultCh <- result{err: err}
			return
		}
		defer response.Body.Close()
		var route RouteResponse
		decodeErr := json.NewDecoder(response.Body).Decode(&route)
		resultCh <- result{status: response.StatusCode, route: route, err: decodeErr}
	}()
	select {
	case <-readiness.waitStarted:
	case <-time.After(time.Second):
		t.Fatal("long-poll request did not enter readiness wait")
	}
	body := readinessJSON(t, baseReadinessReport())
	response, payload := doRequest(t, server, http.MethodPost, "/v1/readiness/node-b", testNodeBToken, body)
	if response.StatusCode != http.StatusOK {
		t.Fatalf("readiness post status = %d body=%s", response.StatusCode, payload)
	}
	select {
	case got := <-resultCh:
		if got.err != nil || got.status != http.StatusOK || !got.route.Ready || got.route.TargetNodeID != "node-b" {
			t.Fatalf("unexpected long-poll result: %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("long-poll did not return after readiness report")
	}
}

func TestHTTPMalformedAuthenticatedReadinessInvalidatesPreviousReady(t *testing.T) {
	server, _ := newHTTPTestServer(t, true)
	defer server.Close()
	// Initially ready from the valid report.
	response, payload := doRequest(t, server, http.MethodGet, "/v1/routes/"+testUUID+"?exclude_node=node-a", testRouteToken, "")
	if response.StatusCode != http.StatusOK {
		t.Fatalf("initial route status = %d", response.StatusCode)
	}
	var route RouteResponse
	if err := json.Unmarshal(payload, &route); err != nil || !route.Ready {
		t.Fatalf("expected initially ready route: %s err=%v", payload, err)
	}
	// A malformed authenticated report must invalidate the old ready state.
	response, _ = doRequest(t, server, http.MethodPost, "/v1/readiness/node-b", testNodeBToken, "{}")
	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("malformed readiness status = %d", response.StatusCode)
	}
	route = RouteResponse{}
	_, payload = doRequest(t, server, http.MethodGet, "/v1/routes/"+testUUID+"?exclude_node=node-a", testRouteToken, "")
	if err := json.Unmarshal(payload, &route); err != nil {
		t.Fatalf("decode route after invalidation: %v", err)
	}
	if route.Ready || !containsReason(route.Reasons, "readiness_missing") {
		t.Fatalf("malformed report left stale ready state: %+v", route)
	}
	// Missing standby_enabled is enough to reject and stay unready.
	report := baseReadinessReport()
	report.StandbyEnabled = nil
	response, _ = doRequest(t, server, http.MethodPost, "/v1/readiness/node-b", testNodeBToken, readinessJSON(t, report))
	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("missing standby_enabled status = %d", response.StatusCode)
	}
	_, payload = doRequest(t, server, http.MethodGet, "/v1/routes/"+testUUID+"?exclude_node=node-a", testRouteToken, "")
	route = RouteResponse{}
	_ = json.Unmarshal(payload, &route)
	if route.Ready {
		t.Fatalf("missing standby_enabled must fail closed: %+v", route)
	}
	// A fresh valid report restores readiness.
	response, _ = doRequest(t, server, http.MethodPost, "/v1/readiness/node-b", testNodeBToken, readinessJSON(t, baseReadinessReport()))
	if response.StatusCode != http.StatusOK {
		t.Fatalf("valid report status = %d", response.StatusCode)
	}
	_, payload = doRequest(t, server, http.MethodGet, "/v1/routes/"+testUUID+"?exclude_node=node-a", testRouteToken, "")
	route = RouteResponse{}
	_ = json.Unmarshal(payload, &route)
	if !route.Ready {
		t.Fatalf("valid report should restore readiness: %+v", route)
	}
}

func TestHTTPReadinessWaitTimesOutUnready(t *testing.T) {
	server, _ := newHTTPTestServer(t, false)
	defer server.Close()
	started := time.Now()
	response, payload := doRequest(t, server, http.MethodGet, "/v1/routes/"+testUUID+"?exclude_node=node-a&wait_ms=120", testRouteToken, "")
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", response.StatusCode)
	}
	if elapsed := time.Since(started); elapsed < 100*time.Millisecond {
		t.Fatalf("wait_ms did not wait, elapsed=%v", elapsed)
	}
	var route RouteResponse
	if err := json.Unmarshal(payload, &route); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if route.Ready || !containsReason(route.Reasons, "readiness_missing") {
		t.Fatalf("expected unready route, got %+v", route)
	}
}

func TestHTTPValidationErrors(t *testing.T) {
	server, _ := newHTTPTestServer(t, true)
	defer server.Close()
	validReport := readinessJSON(t, baseReadinessReport())
	unknownField := strings.Replace(validReport, "{", "{\"unknown\":1,", 1)
	cases := []struct {
		name   string
		method string
		path   string
		token  string
		body   string
		status int
	}{
		{"bad-uuid", http.MethodGet, "/v1/routes/not-a-uuid", testRouteToken, "", http.StatusBadRequest},
		{"bad-exclude", http.MethodGet, "/v1/routes/" + testUUID + "?exclude_node=bad%20node", testRouteToken, "", http.StatusBadRequest},
		{"bad-wait", http.MethodGet, "/v1/routes/" + testUUID + "?wait_ms=99999", testRouteToken, "", http.StatusBadRequest},
		{"route-method", http.MethodPost, "/v1/routes/" + testUUID, testRouteToken, "", http.StatusMethodNotAllowed},
		{"route-extra-slash", http.MethodGet, "/v1/routes/" + testUUID + "/x", testRouteToken, "", http.StatusNotFound},
		{"readiness-node", http.MethodPost, "/v1/readiness/bad%20node", testNodeBToken, validReport, http.StatusBadRequest},
		{"readiness-method", http.MethodGet, "/v1/readiness/node-b", testNodeBToken, "", http.StatusMethodNotAllowed},
		{"readiness-json", http.MethodPost, "/v1/readiness/node-b", testNodeBToken, "{bad", http.StatusBadRequest},
		{"readiness-unknown-field", http.MethodPost, "/v1/readiness/node-b", testNodeBToken, unknownField, http.StatusBadRequest},
		{"readiness-two-values", http.MethodPost, "/v1/readiness/node-b", testNodeBToken, validReport + " {}", http.StatusBadRequest},
		{"readiness-stale-range", http.MethodPost, "/v1/readiness/node-b", testNodeBToken, strings.Replace(validReport, "\"stale_ms\":15000", "\"stale_ms\":10", 1), http.StatusBadRequest},
		{"readiness-schema", http.MethodPost, "/v1/readiness/node-b", testNodeBToken, strings.Replace(validReport, "\"schema_version\":2", "\"schema_version\":1", 1), http.StatusBadRequest},
		{"unknown-path", http.MethodGet, "/v1/nope", testRouteToken, "", http.StatusNotFound},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			response, payload := doRequest(t, server, testCase.method, testCase.path, testCase.token, testCase.body)
			if response.StatusCode != testCase.status {
				t.Fatalf("status = %d, want %d, body=%s", response.StatusCode, testCase.status, payload)
			}
		})
	}
}

func TestHTTPRejectsOversizedReadinessBody(t *testing.T) {
	server, _ := newHTTPTestServer(t, true)
	defer server.Close()
	oversized := bytes.Repeat([]byte("a"), (1<<20)+10)
	response, _ := doRequest(t, server, http.MethodPost, "/v1/readiness/node-b", testNodeBToken, string(oversized))
	if response.StatusCode != http.StatusBadRequest && response.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body status = %d", response.StatusCode)
	}
}

func TestHTTPHandlerRequiresRouteAndNodeTokens(t *testing.T) {
	engine := NewEngine(fakePlacementSource{view: baseView(time.Now())}, fakePlayerData{testUUID: baseQuery()}, NewMemoryReadiness())
	if _, err := NewHTTPHandler(engine, NewMemoryReadiness(), "", testNodeTokens(), time.Second); err == nil {
		t.Fatal("expected empty route token to be rejected")
	}
	if _, err := NewHTTPHandler(engine, NewMemoryReadiness(), testRouteToken, nil, time.Second); err == nil {
		t.Fatal("expected missing node tokens to be rejected")
	}
	if _, err := NewHTTPHandler(engine, NewMemoryReadiness(), testRouteToken, map[string]string{"bad node": "x"}, time.Second); err == nil {
		t.Fatal("expected invalid node id to be rejected")
	}
	if _, err := NewHTTPHandler(engine, NewMemoryReadiness(), testRouteToken, map[string]string{"node-b": " "}, time.Second); err == nil {
		t.Fatal("expected empty node token to be rejected")
	}
}

func TestValidateTokenSeparation(t *testing.T) {
	valid := map[string]string{"node-a": "node-a-token", "node-b": "node-b-token"}
	if err := ValidateTokenSeparation("route-token", valid, "placement-token", "player-token"); err != nil {
		t.Fatalf("valid token separation rejected: %v", err)
	}
	cases := []struct {
		name  string
		route string
		nodes map[string]string
		other []string
	}{
		{"duplicate-node-tokens", "route", map[string]string{"node-a": "dup", "node-b": "dup"}, nil},
		{"route-equals-node", "node-a-token", map[string]string{"node-a": "node-a-token"}, nil},
		{"other-equals-route", "route-token", map[string]string{"node-a": "node-a-token"}, []string{"route-token"}},
		{"other-equals-node", "route-token", map[string]string{"node-a": "node-a-token"}, []string{"node-a-token"}},
		{"duplicate-others", "route-token", map[string]string{"node-a": "node-a-token"}, []string{"same", "same"}},
		{"empty-other", "route-token", map[string]string{"node-a": "node-a-token"}, []string{""}},
		{"empty-route", "", map[string]string{"node-a": "node-a-token"}, nil},
		{"no-nodes", "route-token", nil, nil},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if err := ValidateTokenSeparation(testCase.route, testCase.nodes, testCase.other...); err == nil {
				t.Fatalf("expected %s to be rejected", testCase.name)
			}
		})
	}
}

func TestHTTPHandlerRejectsDuplicateCredentials(t *testing.T) {
	engine := NewEngine(fakePlacementSource{view: baseView(time.Now())}, fakePlayerData{testUUID: baseQuery()}, NewMemoryReadiness())
	if _, err := NewHTTPHandler(engine, NewMemoryReadiness(), testRouteToken,
		map[string]string{"node-a": "shared", "node-b": "shared"}, time.Second); err == nil {
		t.Fatal("expected duplicate per-node tokens to be rejected")
	}
	if _, err := NewHTTPHandler(engine, NewMemoryReadiness(), testRouteToken,
		map[string]string{"node-a": testRouteToken}, time.Second); err == nil {
		t.Fatal("expected route token reused as a node token to be rejected")
	}
	if _, err := NewHTTPHandler(engine, NewMemoryReadiness(), testRouteToken,
		map[string]string{"node-a": "node-a-token", "node-b": "node-b-token"}, time.Second); err != nil {
		t.Fatalf("distinct tokens should be accepted: %v", err)
	}
}
