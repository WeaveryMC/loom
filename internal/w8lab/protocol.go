package w8lab

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Bridge protocol is the acceptance-owned JSON-lines v2 session. A bridge
// response carries raw observations only; no verdicts/expected/assertion fields.
type BridgeRequest struct {
	SessionID string          `json:"session_id"`
	RequestID string          `json:"request_id"`
	Op        string          `json:"op"`
	Params    json.RawMessage `json:"params"`
}

type BridgeResponse struct {
	RequestID string           `json:"request_id"`
	Events    []map[string]any `json:"events"`
	Snapshots []map[string]any `json:"snapshots"`
	Result    any              `json:"result,omitempty"`
	Error     *string          `json:"error"`
}

// RPCRequest/Response are the internal loopback protocol between the bridge and
// its independent authority/node OS processes. Only the bridge talks to these.
type RPCRequest struct {
	Op     string          `json:"op"`
	OpID   string          `json:"op_id,omitempty"`
	Params json.RawMessage `json:"params"`
}

type RPCResponse struct {
	Result json.RawMessage `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

func writeJSONLine(w io.Writer, v any) error {
	line, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = w.Write(append(line, '\n'))
	return err
}

func (r BridgeResponse) MarshalLine() ([]byte, error) { return json.Marshal(r) }

func boolPtr(v bool) *bool { return &v }

func ErrorString(err error) *string {
	if err == nil {
		return nil
	}
	s := err.Error()
	return &s
}

// LoopbackClient calls one lab process over 127.0.0.1.
type LoopbackClient struct {
	base   string
	client *http.Client
}

func NewLoopbackClient(base string, timeout time.Duration) *LoopbackClient {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &LoopbackClient{base: strings.TrimRight(base, "/"), client: &http.Client{Timeout: timeout}}
}

func (c *LoopbackClient) Call(ctx context.Context, op string, params any, out any) error {
	body, err := json.Marshal(params)
	if err != nil {
		return err
	}
	reqBody, err := json.Marshal(RPCRequest{Op: op, Params: body})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/rpc", bytes.NewReader(reqBody))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("rpc %s HTTP %d: %s", op, resp.StatusCode, strings.TrimSpace(string(b)))
	}
	var rr RPCResponse
	if err := json.NewDecoder(resp.Body).Decode(&rr); err != nil {
		return err
	}
	if rr.Error != "" {
		return fmt.Errorf("%s", rr.Error)
	}
	if out != nil && len(rr.Result) > 0 {
		if err := json.Unmarshal(rr.Result, out); err != nil {
			return err
		}
	}
	return nil
}

func (c *LoopbackClient) Status(ctx context.Context, out any) error {
	return c.Call(ctx, "status", map[string]any{}, out)
}

// ServeRPC runs an internal lab process RPC server and prints READY <url> to
// stdout once the listener is bound. The bridge reads that line to discover the
// dynamically allocated loopback port.
type RPCHandler func(ctx context.Context, req RPCRequest) (any, error)
type RPCServer struct {
	handler RPCHandler
	server  *http.Server
	url     string
}

func ServeRPC(handler RPCHandler) (*RPCServer, error) { return ServeRPCAt(handler, "127.0.0.1:0") }

func ServeRPCAt(handler RPCHandler, addr string) (*RPCServer, error) {
	mux := http.NewServeMux()
	s := &RPCServer{handler: handler}
	mux.HandleFunc("/rpc", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST required", http.StatusMethodNotAllowed)
			return
		}
		var req RPCRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 8<<20)).Decode(&req); err != nil {
			writeHTTPJSON(w, http.StatusBadRequest, RPCResponse{Error: err.Error()})
			return
		}
		res, err := s.handler(r.Context(), req)
		if err != nil {
			writeHTTPJSON(w, http.StatusOK, RPCResponse{Error: err.Error()})
			return
		}
		data, err := json.Marshal(res)
		if err != nil {
			writeHTTPJSON(w, http.StatusOK, RPCResponse{Error: err.Error()})
			return
		}
		writeHTTPJSON(w, http.StatusOK, RPCResponse{Result: data})
	})
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	ln, err := netListenAddr(addr)
	if err != nil {
		return nil, err
	}
	s.url = "http://" + ln.Addr().String()
	s.server = &http.Server{Handler: mux}
	go func() { _ = s.server.Serve(ln) }()
	fmt.Fprintf(osStdout(), "READY %s\n", s.url)
	return s, nil
}

func (s *RPCServer) Close() error {
	if s == nil || s.server == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return s.server.Shutdown(ctx)
}
func (s *RPCServer) URL() string { return s.url }

func writeHTTPJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
