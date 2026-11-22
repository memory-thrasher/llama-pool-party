package main

import (
	"bufio"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// stubCoordinator serves a canned /pool/classes body and checks the auth.
func stubCoordinator(t *testing.T, body string, status int) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/pool/classes" {
			t.Errorf("unexpected path: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if got := r.Header.Get("Authorization"); got != "Bearer testtok" {
			t.Errorf("authorization = %q, want Bearer testtok", got)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
}

const canned = `{
  "protocol": 1,
  "classes": [
    {"tag":"pool-text-md","member_count":2,"min_ctx":262144,"max_ctx":262144,
     "advertised_ctx":262144,"available":1,"idle":1,"serving":1,"queued":3},
    {"tag":"pool-image-text-xs","member_count":1,"min_ctx":32768,"max_ctx":32768,
     "advertised_ctx":32768,"available":1,"idle":1,"serving":0,"queued":0}
  ]
}`

// client wires the MCP server to pipes and speaks one line at a time.
type client struct {
	t   *testing.T
	in  io.WriteCloser
	res *bufio.Reader
	wg  sync.WaitGroup
}

func newClient(t *testing.T, coord string) *client {
	t.Helper()
	cr, cw := io.Pipe()
	rr, rw := io.Pipe()
	c := &client{t: t, in: cw, res: bufio.NewReader(rr)}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		_ = New(coord, "testtok").Serve(cr, rw)
	}()
	return c
}

func (c *client) send(line string) {
	c.t.Helper()
	if _, err := c.in.Write([]byte(line + "\n")); err != nil {
		c.t.Fatalf("send: %v", err)
	}
}

func (c *client) resp() map[string]any {
	c.t.Helper()
	b, err := c.res.ReadString('\n')
	if err != nil {
		c.t.Fatalf("resp: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(b), &m); err != nil {
		c.t.Fatalf("resp not json: %v: %s", err, b)
	}
	return m
}

func (c *client) close() {
	_ = c.in.Close()
	c.wg.Wait()
}

// initialize runs the handshake and proves the initialized notification
// produces no response line (the ping's id must be the next line read).
func (c *client) initialize() {
	c.t.Helper()
	c.send(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"0"}}}`)
	m := c.resp()
	res, _ := m["result"].(map[string]any)
	if res == nil {
		c.t.Fatalf("initialize result missing: %v", m)
	}
	info, _ := res["serverInfo"].(map[string]any)
	if info["name"] != serverName {
		c.t.Fatalf("serverInfo = %v", info)
	}
	c.send(`{"jsonrpc":"2.0","method":"notifications/initialized"}`)
	c.send(`{"jsonrpc":"2.0","id":2,"method":"ping"}`)
	m = c.resp()
	if id, _ := m["id"].(float64); id != 2 {
		c.t.Fatalf("ping id = %v (a response leaked for the notification?)", m["id"])
	}
}

func (c *client) callPoolStatus(id float64) map[string]any {
	c.t.Helper()
	c.send(`{"jsonrpc":"2.0","id":` + itoa(int(id)) + `,"method":"tools/call","params":{"name":"pool_status","arguments":{}}}`)
	m := c.resp()
	res, _ := m["result"].(map[string]any)
	if res == nil {
		c.t.Fatalf("tools/call result missing: %v", m)
	}
	return res
}

func (c *client) reportText(res map[string]any) (map[string]any, bool) {
	c.t.Helper()
	content, _ := res["content"].([]any)
	if len(content) != 1 {
		c.t.Fatalf("content = %v", content)
	}
	cm, _ := content[0].(map[string]any)
	text, _ := cm["text"].(string)
	var report map[string]any
	if err := json.Unmarshal([]byte(text), &report); err != nil {
		c.t.Fatalf("report not json: %v: %s", err, text)
	}
	isErr, _ := res["isError"].(bool)
	return report, isErr
}

func TestMCP_InitializeListCall(t *testing.T) {
	stub := stubCoordinator(t, canned, 200)
	defer stub.Close()
	c := newClient(t, stub.URL)
	defer c.close()
	c.initialize()

	// tools/list
	c.send(`{"jsonrpc":"2.0","id":3,"method":"tools/list","params":{}}`)
	m := c.resp()
	res, _ := m["result"].(map[string]any)
	tools, _ := res["tools"].([]any)
	if len(tools) != 1 {
		t.Fatalf("tools = %v", tools)
	}
	tm, _ := tools[0].(map[string]any)
	if tm["name"] != toolPoolStatus {
		t.Fatalf("tool name = %v", tm["name"])
	}
	desc, _ := tm["description"].(string)
	for _, want := range []string{"DISPATCH RULE", "available > 0", "deepinfra"} {
		if !strings.Contains(desc, want) {
			t.Fatalf("tool description missing %q: %v", want, desc)
		}
	}
	schema, _ := tm["inputSchema"].(map[string]any)
	if schema["type"] != "object" {
		t.Fatalf("inputSchema = %v", schema)
	}

	// tools/call
	res = c.callPoolStatus(4)
	if isErr, _ := res["isError"].(bool); isErr {
		t.Fatalf("isError = true: %v", res)
	}
	report, _ := c.reportText(res)
	if report["coord"] != stub.URL {
		t.Fatalf("coord = %v", report["coord"])
	}
	sums, _ := report["summary"].([]any)
	if len(sums) != 2 {
		t.Fatalf("summary = %v", sums)
	}
	s0, _ := sums[0].(map[string]any)
	if s0["tag"] != "pool-text-md" || s0["available"].(float64) != 1 || s0["queued"].(float64) != 3 {
		t.Fatalf("summary[0] = %v", s0)
	}
	// the coordinator's class rows pass through verbatim
	classes, _ := report["classes"].([]any)
	c0, _ := classes[0].(map[string]any)
	if c0["advertised_ctx"].(float64) != 262144 {
		t.Fatalf("pass-through lost advertised_ctx: %v", c0)
	}
}

func TestMCP_CoordinatorDown_IsError(t *testing.T) {
	// 127.0.0.1:1 is the ihost discard port, conventionally unbound
	c := newClient(t, "http://127.0.0.1:1")
	defer c.close()
	c.initialize()
	res := c.callPoolStatus(4)
	if isErr, _ := res["isError"].(bool); !isErr {
		t.Fatalf("isError = false, want true: %v", res)
	}
	content, _ := res["content"].([]any)
	cm, _ := content[0].(map[string]any)
	text, _ := cm["text"].(string)
	if !strings.Contains(text, "unreachable") {
		t.Fatalf("text = %q", text)
	}
}

func TestMCP_UnknownToolAndMethod(t *testing.T) {
	stub := stubCoordinator(t, canned, 200)
	defer stub.Close()
	c := newClient(t, stub.URL)
	defer c.close()
	c.initialize()

	c.send(`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"nope","arguments":{}}}`)
	m := c.resp()
	errM, _ := m["error"].(map[string]any)
	if errM == nil || errM["code"].(float64) != -32602 {
		t.Fatalf("unknown tool error = %v", m)
	}

	c.send(`{"jsonrpc":"2.0","id":6,"method":"bogus/method","params":{}}`)
	m = c.resp()
	errM, _ = m["error"].(map[string]any)
	if errM == nil || errM["code"].(float64) != -32601 {
		t.Fatalf("unknown method error = %v", m)
	}
}

func TestMCP_MalformedLineDoesNotKillServer(t *testing.T) {
	stub := stubCoordinator(t, canned, 200)
	defer stub.Close()
	c := newClient(t, stub.URL)
	defer c.close()
	c.initialize()
	// a malformed line gets a JSON-RPC parse error (id null per spec) and
	// the server keeps serving; alternate send/read so the unbuffered test
	// pipes never deadlock
	c.send(`{not json`)
	m := c.resp()
	errM, _ := m["error"].(map[string]any)
	if errM == nil || errM["code"].(float64) != -32700 {
		t.Fatalf("parse error response = %v", m)
	}
	c.send(`{"jsonrpc":"2.0","id":9,"method":"ping"}`)
	m = c.resp()
	if id, _ := m["id"].(float64); id != 9 {
		t.Fatalf("server died after malformed line: %v", m)
	}
}

func TestMCP_OldShapeCoordinatorStillUsable(t *testing.T) {
	// a coordinator without the capacity fields (pre-extension binary) must
	// produce a usable report, not an error; absent fields are omitted from
	// the summary rather than faked
	old := `{"protocol":1,"classes":[{"tag":"pool-text-md","member_count":2,"min_ctx":262144,"max_ctx":262144,"advertised_ctx":262144}]}`
	stub := stubCoordinator(t, old, 200)
	defer stub.Close()
	c := newClient(t, stub.URL)
	defer c.close()
	c.initialize()
	res := c.callPoolStatus(4)
	if isErr, _ := res["isError"].(bool); isErr {
		t.Fatalf("isError = true for the old-shape coordinator: %v", res)
	}
	report, _ := c.reportText(res)
	classes, _ := report["classes"].([]any)
	c0, _ := classes[0].(map[string]any)
	if c0["member_count"].(float64) != 2 {
		t.Fatalf("pass-through lost member_count: %v", c0)
	}
	sums, _ := report["summary"].([]any)
	s0, _ := sums[0].(map[string]any)
	if _, present := s0["available"]; present {
		t.Fatalf("summary should omit absent capacity fields: %v", s0)
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
