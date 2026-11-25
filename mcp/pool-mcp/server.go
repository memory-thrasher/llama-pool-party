package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// protocolVersion is the MCP protocol version this server speaks. Clients
// negotiate on initialize; we accept any and answer with our own.
const protocolVersion = "2025-06-18"

const serverName = "llama-pool"

// toolPoolStatus is the one tool the server exposes.
const toolPoolStatus = "pool_status"

const toolDescription = `Report the current llama-pool GPU-pool capacity. Per class: member_count (loaded members), available (members with a free slot right now), idle, serving, and queued (jobs waiting for the class). Classes are the pool's rungs: the size buckets (pool-text-md, pool-image-text-xs) and the identity rungs (pool-text, pool-text-<family>, pool-text-<family>-<band>, ... - a model serves every rung its identity defines, so pool-text-qwen-md serves any qwen model in the md band). DISPATCH RULE - call this BEFORE dispatching a sub-agent to a pool class (pool-text-md, pool-image-text-xs, or an identity rung): if that class shows available > 0, dispatch to the pool class; if available == 0 and queued > 0 (the pool is busy), defer that work to a deepinfra model instead of queueing behind the pool (e.g. deepinfra/deepseek-ai/DeepSeek-V4.1-Flash; the -flex and -priority ids are 0.8x/1.5x tiers). If isError is true (coordinator unreachable), use deepinfra as well.`

// rpcRequest is one inbound JSON-RPC 2.0 message.
type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// rpcResponse is one outbound JSON-RPC 2.0 message.
type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// Server answers MCP requests on a reader/writer pair. One JSON object per
// line each way (the MCP stdio convention).
type Server struct {
	coord  string
	token  string
	client *http.Client
}

// New returns a server for the coordinator at coord.
func New(coord, token string) *Server {
	return &Server{
		coord:  coord,
		token:  token,
		client: &http.Client{Timeout: 10 * time.Second},
	}
}

// Serve reads newline-delimited JSON-RPC from in and writes responses to out
// until in is closed. It never writes anything to out that is not a single
// JSON object per line (logs go to stderr, not here - stdout is the protocol
// channel).
func (s *Server) Serve(in io.Reader, out io.Writer) error {
	enc := json.NewEncoder(out)
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var req rpcRequest
		if err := json.Unmarshal(line, &req); err != nil {
			_ = enc.Encode(rpcResponse{JSONRPC: "2.0", Error: &rpcError{Code: -32700, Message: "parse error"}})
			continue
		}
		resp, isResp := s.handle(&req)
		if !isResp || resp == nil {
			continue // notification: the protocol requires no response
		}
		if err := enc.Encode(resp); err != nil {
			return err
		}
	}
	return sc.Err()
}

// handle dispatches one request. The bool is false for notifications
// (no id / no response required).
func (s *Server) handle(req *rpcRequest) (*rpcResponse, bool) {
	// A response is owed only for requests (id present).
	hasID := len(req.ID) > 0 && string(req.ID) != "null"

	switch req.Method {
	case "initialize":
		result := map[string]any{
			"protocolVersion": protocolVersion,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": serverName, "version": "0.1.0"},
		}
		if hasID {
			return &rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: result}, true
		}
		return nil, false

	case "ping":
		if hasID {
			return &rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}}, true
		}
		return nil, false

	case "tools/list":
		tools := []map[string]any{{
			"name":         toolPoolStatus,
			"description":  toolDescription,
			"inputSchema":  map[string]any{"type": "object", "properties": map[string]any{}},
		}}
		if hasID {
			return &rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{"tools": tools}}, true
		}
		return nil, false

	case "tools/call":
		var call struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &call); err != nil {
			if hasID {
				return &rpcResponse{JSONRPC: "2.0", ID: req.ID,
					Error: &rpcError{Code: -32602, Message: "invalid params: " + err.Error()}}, true
			}
			return nil, false
		}
		if call.Name != toolPoolStatus {
			if hasID {
				return &rpcResponse{JSONRPC: "2.0", ID: req.ID,
					Error: &rpcError{Code: -32602, Message: "unknown tool: " + call.Name}}, true
			}
			return nil, false
		}
		return s.poolStatusCall(req.ID), true

	default:
		if hasID {
			return &rpcResponse{JSONRPC: "2.0", ID: req.ID,
				Error: &rpcError{Code: -32601, Message: "method not found: " + req.Method}}, true
		}
		return nil, false
	}
}

// poolStatusCall fetches the coordinator's /pool/classes and renders it as a
// text content block. Coordinator failure becomes isError=true with a
// readable message (the harness decides what to do - usually fall back to
// another provider).
func (s *Server) poolStatusCall(id json.RawMessage) *rpcResponse {
	text, isErr, errMsg := s.fetchStatus()
	if isErr {
		text = errMsg // the harness reads the message from the text block
	}
	result := map[string]any{
		"content": []map[string]any{{"type": "text", "text": text}},
		"isError": isErr,
	}
	return &rpcResponse{JSONRPC: "2.0", ID: id, Result: result}
}

// fetchStatus returns the report text, whether it is an error, and the
// error message when so.
func (s *Server) fetchStatus() (string, bool, string) {
	req, err := http.NewRequest("GET", s.coord+"/pool/classes", nil)
	if err != nil {
		return "", true, err.Error()
	}
	req.Header.Set("Authorization", "Bearer "+s.token)
	resp, err := s.client.Do(req)
	if err != nil {
		return "", true, "coordinator unreachable: " + err.Error()
	}
	defer resp.Body.Close()
	var body map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		if resp.StatusCode == http.StatusUnauthorized {
			return "", true, "coordinator rejected the token (401); check POOL_MCP_TOKEN"
		}
		return "", true, fmt.Sprintf("bad coordinator response: status=%d: %v", resp.StatusCode, err)
	}
	// Render: the coordinator's class rows verbatim, plus a compact summary
	// the harness can read at a glance.
	classes, _ := body["classes"].([]any)
	type summary struct {
		Tag       string `json:"tag"`
		Members   any    `json:"member_count"`
		Available any    `json:"available,omitempty"`
		Idle      any    `json:"idle,omitempty"`
		Serving   any    `json:"serving,omitempty"`
		Queued    any    `json:"queued,omitempty"`
	}
	sums := []summary{}
	for _, c := range classes {
		cm, ok := c.(map[string]any)
		if !ok {
			continue
		}
		sm := summary{Tag: strOr(cm, "tag")}
		sm.Members = cm["member_count"]
		sm.Available = cm["available"]
		sm.Idle = cm["idle"]
		sm.Serving = cm["serving"]
		sm.Queued = cm["queued"]
		sums = append(sums, sm)
	}
	out := map[string]any{
		"coord":   s.coord,
		"classes": body["classes"],
		"summary": sums,
		"note":    "available = members with a free slot now; queued = jobs waiting for the class",
	}
	text, err := json.Marshal(out)
	if err != nil {
		return "", true, err.Error()
	}
	return string(text), false, ""
}

func strOr(m map[string]any, key string) string {
	if v, ok := m[key].(string); ok {
		return v
	}
	return ""
}
