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

const testToken = "test-route-token"

type waitNotifyingReadiness struct {
	*MemoryReadiness
	once        sync.Once
	waitStarted chan struct{}
}

func (store *waitNotifyingReadiness) Wait(ctx context.Context, timeout time.Duration) bool {
	store.once.Do(func() { close(store.waitStarted) })
	return store.MemoryReadiness.Wait(ctx, timeout)
}

func newHTTPTestServer(t *testing.T, withReadiness bool) (*httptest.Server, *waitNotifyingReadiness) {
	t.Helper()
	readiness := &waitNotifyingReadiness{MemoryReadiness: NewMemoryReadiness(), waitStarted: make(chan struct{})}
	if withReadiness {
		readiness.Report("node-b", baseReport(), time.Now())
	}
	engine := NewEngine(basePlacements(), fakePlayerData{testUUID: baseQuery()}, readiness)
	handler, err := NewHTTPHandler(engine, readiness, testToken, 2*time.Second)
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

func TestHTTPAuthAndHealth(t *testing.T) {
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
	response, payload := doRequest(t, server, http.MethodGet, "/v1/routes/"+testUUID+"?exclude_node=node-a", testToken, "")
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
	if !route.Ready || route.TargetNodeID != "node-b" {
		t.Fatalf("unexpected route: %+v", route)
	}
	response, _ = doRequest(t, server, http.MethodPost, "/v1/readiness/node-b", "", `{}`)
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthorized readiness status = %d", response.StatusCode)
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
		request.Header.Set("Authorization", "Bearer "+testToken)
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
	report := baseReport()
	payload, _ := json.Marshal(report)
	response, body := doRequest(t, server, http.MethodPost, "/v1/readiness/node-b", testToken, string(payload))
	if response.StatusCode != http.StatusOK {
		t.Fatalf("readiness post status = %d body=%s", response.StatusCode, body)
	}
	var ack ReadinessAck
	if err := json.Unmarshal(body, &ack); err != nil || ack.NodeID != "node-b" || ack.StaleMillis != 15000 {
		t.Fatalf("unexpected readiness ack: %s err=%v", body, err)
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

func TestHTTPReadinessWaitTimesOutUnready(t *testing.T) {
	server, _ := newHTTPTestServer(t, false)
	defer server.Close()
	started := time.Now()
	response, payload := doRequest(t, server, http.MethodGet, "/v1/routes/"+testUUID+"?exclude_node=node-a&wait_ms=120", testToken, "")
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
	cases := []struct {
		name   string
		method string
		path   string
		body   string
		status int
	}{
		{"bad-uuid", http.MethodGet, "/v1/routes/not-a-uuid", "", http.StatusBadRequest},
		{"bad-exclude", http.MethodGet, "/v1/routes/" + testUUID + "?exclude_node=bad%20node", "", http.StatusBadRequest},
		{"bad-wait", http.MethodGet, "/v1/routes/" + testUUID + "?wait_ms=99999", "", http.StatusBadRequest},
		{"route-method", http.MethodPost, "/v1/routes/" + testUUID, "", http.StatusMethodNotAllowed},
		{"route-extra-slash", http.MethodGet, "/v1/routes/" + testUUID + "/x", "", http.StatusNotFound},
		{"readiness-node", http.MethodPost, "/v1/readiness/bad%20node", "{}", http.StatusBadRequest},
		{"readiness-method", http.MethodGet, "/v1/readiness/node-b", "", http.StatusMethodNotAllowed},
		{"readiness-json", http.MethodPost, "/v1/readiness/node-b", "{bad", http.StatusBadRequest},
		{"readiness-unknown-field", http.MethodPost, "/v1/readiness/node-b", `{"active":true,"unknown":1}`, http.StatusBadRequest},
		{"readiness-two-values", http.MethodPost, "/v1/readiness/node-b", `{} {}`, http.StatusBadRequest},
		{"readiness-stale-range", http.MethodPost, "/v1/readiness/node-b", `{"stale_ms":10}`, http.StatusBadRequest},
		{"unknown-path", http.MethodGet, "/v1/nope", "", http.StatusNotFound},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			body := testCase.body
			if body == `{"active":true,"unknown":1}` || testCase.name == "readiness-two-values" {
				// body already set; keep explicit strings out of the table for readability
			}
			response, payload := doRequest(t, server, testCase.method, testCase.path, testToken, body)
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
	response, _ := doRequest(t, server, http.MethodPost, "/v1/readiness/node-b", testToken, string(oversized))
	if response.StatusCode != http.StatusBadRequest && response.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body status = %d", response.StatusCode)
	}
}

func TestHTTPHandlerRequiresToken(t *testing.T) {
	engine := NewEngine(basePlacements(), fakePlayerData{testUUID: baseQuery()}, NewMemoryReadiness())
	if _, err := NewHTTPHandler(engine, NewMemoryReadiness(), "", time.Second); err == nil {
		t.Fatal("expected empty token to be rejected")
	}
}
