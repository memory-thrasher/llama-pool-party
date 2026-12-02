package server

// WS-21: direct-intake POST /v1/chat/completions (DESIGN-direct-intake §6.1,
// §7). A pi-shaped OpenAI client points at the coordinator root with no local
// router and is dispatched to a FakeRouter member: the streamed and blob
// completions, every terminal code (envelope delivered, then the pipe
// closed), the queued keepalive, the intake ordering (refusals stage nothing,
// a stage/Register failure leaves no phantom pending row, a terminal before
// attach is rendered), the status-filtered dedupe, the conv_key continuity
// golden, and the router-origin push read-error regression.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"pool-coordinator/internal/config"
	"pool-coordinator/internal/pooldb"
	"pool-coordinator/protocol/go/poolproto"
)

// harnessResult is one whole harness response.
type harnessResult struct {
	status int
	header http.Header
	body   string
	err    error
}

// harnessPost is the pi-shaped client: Bearer B against the coordinator root,
// POST /v1/chat/completions, the whole response read.
func harnessPost(ctx context.Context, env *e2eEnv, body []byte, hdr map[string]string) harnessResult {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, env.baseURL+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return harnessResult{err: err}
	}
	req.Header.Set("Authorization", "Bearer "+env.token)
	req.Header.Set("Content-Type", "application/json")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return harnessResult{err: err}
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	return harnessResult{status: res.StatusCode, header: res.Header, body: string(b), err: err}
}

func harnessAsync(ctx context.Context, env *e2eEnv, body []byte, hdr map[string]string) <-chan harnessResult {
	ch := make(chan harnessResult, 1)
	go func() { ch <- harnessPost(ctx, env, body, hdr) }()
	return ch
}

func waitHarness(t *testing.T, ch <-chan harnessResult, timeout time.Duration) harnessResult {
	t.Helper()
	select {
	case res := <-ch:
		if res.err != nil {
			t.Fatalf("harness request: %v", res.err)
		}
		return res
	case <-time.After(timeout):
		t.Fatalf("harness response did not end within %s (held socket hangs)", timeout)
	}
	return harnessResult{}
}

// chatBody is a chat-completions request body.
func chatBody(model string, stream bool, content string) []byte {
	b, _ := json.Marshal(map[string]any{"model": model, "stream": stream,
		"messages": []any{map[string]any{"role": "user", "content": content}}})
	return b
}

// childSSE is the serving child's raw stream lines as the router pushes them.
func childSSE(contents ...string) []string {
	var out []string
	for _, c := range contents {
		b, _ := json.Marshal(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"content": c}}}})
		out = append(out, "data: "+string(b), "")
	}
	return out
}

// sseData returns the payloads of the data: events of an SSE body, in order.
func sseData(raw string) []string {
	var out []string
	for _, ev := range strings.Split(raw, "\n\n") {
		if p, ok := strings.CutPrefix(ev, "data: "); ok {
			out = append(out, p)
		}
	}
	return out
}

// sseContent concatenates the delta contents of the stream's chunks.
func sseContent(t *testing.T, raw string) string {
	t.Helper()
	var sb strings.Builder
	for _, p := range sseData(raw) {
		if p == "[DONE]" {
			continue
		}
		var c struct {
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if err := json.Unmarshal([]byte(p), &c); err != nil {
			t.Fatalf("malformed SSE chunk %q: %v", p, err)
		}
		for _, ch := range c.Choices {
			sb.WriteString(ch.Delta.Content)
		}
	}
	return sb.String()
}

// assertInterrupted asserts the rendered terminal of an interrupted stream:
// a network_error finish chunk + an error chunk carrying wantMsg + [DONE] last.
func assertInterrupted(t *testing.T, raw, wantMsg string) {
	t.Helper()
	data := sseData(raw)
	if len(data) < 3 || data[len(data)-1] != "[DONE]" {
		t.Fatalf("stream does not end with the rendered terminal + [DONE]:\n%s", raw)
	}
	var fin struct {
		Choices []struct {
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	must(t, json.Unmarshal([]byte(data[len(data)-3]), &fin))
	if len(fin.Choices) != 1 || fin.Choices[0].FinishReason != "network_error" {
		t.Fatalf("finish chunk = %s, want finish_reason network_error", data[len(data)-3])
	}
	var ec struct {
		Error struct {
			Type, Message string
		} `json:"error"`
	}
	must(t, json.Unmarshal([]byte(data[len(data)-2]), &ec))
	if ec.Error.Type != "server_error" || !strings.Contains(ec.Error.Message, wantMsg) ||
		!strings.Contains(fin.Error.Message, wantMsg) {
		t.Fatalf("error chunk = %s, want a server_error carrying %q", data[len(data)-2], wantMsg)
	}
}

// directJobID waits for the newest coordinator-origin job row.
func directJobID(t *testing.T, env *e2eEnv, ctx context.Context) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		id, err := env.db.FirstString(ctx,
			"select id from queue_jobs where originating_router_id is null order by created_at desc limit 1")
		if err == nil && id != "" {
			return id
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("no direct-intake job row")
	return ""
}

// assertNoHeldState asserts the job left no relay pipe and no waiter behind.
func assertNoHeldState(t *testing.T, env *e2eEnv, jobID string) {
	t.Helper()
	env.srv.pipesMu.Lock()
	_, pipe := env.srv.pipes[jobID]
	env.srv.pipesMu.Unlock()
	env.srv.waitersMu.Lock()
	_, waiter := env.srv.waiters[jobID]
	env.srv.waitersMu.Unlock()
	if pipe || waiter {
		t.Fatalf("job %s left held state behind (pipe=%v waiter=%v)", jobID, pipe, waiter)
	}
}

// waitLog waits for a coordinator log line containing substr.
func waitLog(t *testing.T, env *e2eEnv, substr string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !strings.Contains(env.logs.String(), substr) {
		if time.Now().After(deadline) {
			t.Fatalf("no log line %q in %s", substr, timeout)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// assertCanaryAbsentInLogs is the D-I1 log check.
func assertCanaryAbsentInLogs(t *testing.T, env *e2eEnv, canary string) {
	t.Helper()
	if strings.Contains(env.logs.String(), canary) {
		t.Fatalf("canary found in coordinator logs (D-I1):\n%s", truncate([]byte(env.logs.String()), 4000))
	}
}

// TestWS21_E2E_Stream: the GPU-less harness, no local router, gets a streamed
// completion from a FakeRouter member: the child's data lines relayed
// verbatim (no double framing, blanks dropped), [DONE] last, the SSE headers,
// a coordinator-origin row with the fork's conv_key, one ok records row, the
// body purged, and the prompt canary nowhere.
func TestWS21_E2E_Stream(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	fr := ws15Router(t, env, "ws21-srv")

	canary := makeCanary40(t)
	body := chatBody("pool-text-md", true, canary+" say hello")
	ch := harnessAsync(ctx, env, body, nil)

	of := nextOffer(t, fr, ctx, 15*time.Second)
	lines := append(childSSE("Hello", " world"), "data: [DONE]", "")
	must(t, fr.AcceptAndServe(ctx, of.JobID, len(body), "", lines))
	res := waitHarness(t, ch, 15*time.Second)

	if res.status != http.StatusOK || res.header.Get("Content-Type") != "text/event-stream" ||
		res.header.Get("X-Accel-Buffering") != "no" {
		t.Fatalf("status %d, headers %v", res.status, res.header)
	}
	want := lines[0] + "\n\n" + lines[2] + "\n\n" + "data: [DONE]\n\n"
	if res.body != want {
		t.Fatalf("harness stream =\n%q\nwant\n%q", res.body, want)
	}
	if got := sseContent(t, res.body); got != "Hello world" {
		t.Fatalf("content = %q", got)
	}
	t.Logf("harness stream (%d bytes):\n%s", len(res.body), res.body)

	rows, err := env.db.Query(ctx, fmt.Sprintf(
		"select originating_router_id is null, priority, conv_key, est_prompt_tokens, origin_template_hash is null from queue_jobs where id = %s",
		pooldb.UUID(of.JobID)))
	must(t, err)
	wantRow := fmt.Sprintf("t,live,%s,%d,t", sha256hex(string(body)), len(body)/4)
	if len(rows) != 1 || rows[0] != wantRow {
		t.Fatalf("queue_jobs row = %v, want %s", rows, wantRow)
	}
	waitRecord(t, env, ctx, of.JobID, 10*time.Second)
	assertOneRecord(t, env, ctx, of.JobID, "t", "", "live", "", "")
	assertBodyPurged(t, env.dataDir, of.JobID)
	assertNoHeldState(t, env, of.JobID)
	assertCanaryAbsentInLogs(t, env, canary)
	assertCanaryAbsentInDB(t, env, ctx, canary)
	assertCanaryAbsentInDir(t, env.dataDir, canary)
}

// TestWS21_E2E_Blob: stream:false relays the child's blob, lines re-joined
// with "\n", as application/json, no keepalives.
func TestWS21_E2E_Blob(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	fr := ws15Router(t, env, "ws21-blob")

	body := chatBody("pool-text-md", false, "say hello")
	ch := harnessAsync(ctx, env, body, nil)
	of := nextOffer(t, fr, ctx, 15*time.Second)
	blob := []string{`{"object":"chat.completion",`, `"choices":[{"index":0,"message":{"role":"assistant","content":"Hello blob"},"finish_reason":"stop"}]}`}
	must(t, fr.AcceptAndServe(ctx, of.JobID, len(body), "", blob))
	res := waitHarness(t, ch, 15*time.Second)

	if res.status != http.StatusOK || res.header.Get("Content-Type") != "application/json" {
		t.Fatalf("status %d, headers %v", res.status, res.header)
	}
	if res.body != strings.Join(blob, "\n") {
		t.Fatalf("blob = %q", res.body)
	}
	var c struct {
		Choices []struct {
			Message struct{ Content string } `json:"message"`
		} `json:"choices"`
	}
	must(t, json.Unmarshal([]byte(res.body), &c))
	if len(c.Choices) != 1 || c.Choices[0].Message.Content != "Hello blob" {
		t.Fatalf("blob content = %+v", c)
	}
	t.Logf("harness blob: %s", res.body)
	waitRecord(t, env, ctx, of.JobID, 10*time.Second)
	assertOneRecord(t, env, ctx, of.JobID, "t", "", "live", "", "")
}

// TestWS21_Terminals: every terminal code reaches the held harness socket as
// the rendered envelope (network_error finish chunk + error chunk + [DONE])
// and closes it; one records row with the code; body purged; no pipe or
// waiter left. The overflow carries the D-C5 substring.
func TestWS21_Terminals(t *testing.T) {
	type tc struct {
		name  string
		opts  e2eOpts
		down  bool // the member is disconnected: the job stays pending
		drive func(t *testing.T, env *e2eEnv, fr *FakeRouter, jobID string, body []byte)
		code  string
		msg   string
		lines int // relayed child data lines before the terminal
	}
	cases := []tc{
		{name: "expiry", opts: e2eOpts{jobExpiryMS: 3000},
			drive: func(t *testing.T, env *e2eEnv, fr *FakeRouter, jobID string, body []byte) {},
			code:  poolproto.ErrorOther, msg: "job expired after 3s"},
		{name: "model_gone",
			drive: func(t *testing.T, env *e2eEnv, fr *FakeRouter, jobID string, body []byte) {
				ctx := context.Background()
				must(t, fr.PostCapacity(ctx, []poolproto.ModelEntry{}))
				fr.SetPolicy(RejectPolicy{Reason: "no_slot"})
				must(t, fr.DecideAndRespond(ctx, poolproto.WorkOffer{JobID: jobID}, len(body), "", nil))
			},
			code: poolproto.ErrorModelGone, msg: "no loaded member for class pool-text-md"},
		{name: "overflow_D-C5",
			drive: func(t *testing.T, env *e2eEnv, fr *FakeRouter, jobID string, body []byte) {
				must(t, fr.AcceptAndError(context.Background(), jobID, poolproto.StagePreToken, poolproto.ErrorOverflow, "prompt too long"))
			},
			code: "pre_token", msg: "exceeds the available context size"},
		{name: "running_cap", opts: e2eOpts{runningCapMS: 2000},
			drive: func(t *testing.T, env *e2eEnv, fr *FakeRouter, jobID string, body []byte) {
				must(t, fr.AcceptAndHold(context.Background(), jobID))
			},
			code: poolproto.ErrorOther, msg: "service timeout after"},
		{name: "mid_stream_error",
			drive: func(t *testing.T, env *e2eEnv, fr *FakeRouter, jobID string, body []byte) {
				ctx := context.Background()
				must(t, fr.AcceptAndHold(ctx, jobID))
				must(t, fr.PostError(ctx, jobID, poolproto.StageMidStream, poolproto.ErrorCrash, "child crashed mid-stream"))
			},
			code: poolproto.ErrorCrash, msg: "child crashed mid-stream"},
		{name: "coordinator_restart", down: true,
			drive: func(t *testing.T, env *e2eEnv, fr *FakeRouter, jobID string, body []byte) {
				disp := env.srv.Dispatcher()
				must(t, disp.DropMemory())
				resumed, failed, err := disp.Reload()
				must(t, err)
				if resumed != 0 || failed != 1 {
					t.Fatalf("reload = (%d resumed, %d failed), want (0, 1): a pending direct job is not re-registered", resumed, failed)
				}
			},
			code: "coordinator_restart", msg: "coordinator restarted"},
		{name: "push_read_error", opts: e2eOpts{runningCapMS: 60000},
			drive: func(t *testing.T, env *e2eEnv, fr *FakeRouter, jobID string, body []byte) {
				must(t, fr.AcceptAndDieMidPush(context.Background(), jobID, len(body), "", childSSE("partial")))
			},
			code: poolproto.ErrorOther, msg: "response push broke mid-stream", lines: 1},
		{name: "push_eof_without_done", opts: e2eOpts{runningCapMS: 3000},
			drive: func(t *testing.T, env *e2eEnv, fr *FakeRouter, jobID string, body []byte) {
				// a clean push EOF with no [DONE] and no terminal event: the
				// bounded envelope wait expires and the interruption renders
				_, err := fr.AcceptAndServePaced(context.Background(), jobID, len(body), "", childSSE("half", " a reply"), 0)
				must(t, err)
			},
			code: poolproto.ErrorOther, msg: "response ended without completion (serving member may have failed)", lines: 2},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := newE2EWith(t, c.opts)
			ctx := context.Background()
			fr := ws15Router(t, env, "ws21-"+c.name)
			if c.down {
				fr.Disconnect()
				for env.srv.Connected(fr.ID()) {
					time.Sleep(20 * time.Millisecond)
				}
			}
			body := chatBody("pool-text-md", true, "terminal "+c.name)
			start := time.Now()
			ch := harnessAsync(ctx, env, body, nil)
			var jobID string
			if c.down {
				jobID = directJobID(t, env, ctx)
				waitLog(t, env, "job "+jobID+" parked", 10*time.Second)
			} else {
				jobID = nextOffer(t, fr, ctx, 15*time.Second).JobID
			}
			c.drive(t, env, fr, jobID, body)
			res := waitHarness(t, ch, 30*time.Second)
			if res.status != http.StatusOK {
				t.Fatalf("status %d: %s", res.status, res.body)
			}
			assertInterrupted(t, res.body, c.msg)
			if n := len(sseData(res.body)) - 3; n != c.lines {
				t.Fatalf("relayed %d child data lines before the terminal, want %d:\n%s", n, c.lines, res.body)
			}
			t.Logf("%s after %s:\n%s", c.name, time.Since(start).Truncate(time.Millisecond), res.body)
			waitFailed(t, env, ctx, jobID, 15*time.Second)
			assertOneRecord(t, env, ctx, jobID, "f", c.code, "live", "", "")
			assertBodyPurged(t, env.dataDir, jobID)
			assertNoHeldState(t, env, jobID)
			if c.name == "push_read_error" && time.Since(start) > 15*time.Second {
				t.Fatalf("push read error rendered after %s: it waited for the running cap", time.Since(start))
			}
		})
	}
}

// TestWS21_Keepalive_Queued30s: a stream queued for >30s (pi's idle timeout)
// gets SSE keepalive comments every 15s until its first data line, and
// still completes.
func TestWS21_Keepalive_Queued30s(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	fr := ws15Router(t, env, "ws21-ka")

	body := chatBody("pool-text-md", true, "queued for a while")
	ch := harnessAsync(ctx, env, body, nil)
	of := nextOffer(t, fr, ctx, 15*time.Second)
	time.Sleep(32 * time.Second) // queued: offered, not accepted
	must(t, fr.AcceptAndServe(ctx, of.JobID, len(body), "", append(childSSE("late", " but whole"), "data: [DONE]", "")))
	res := waitHarness(t, ch, 15*time.Second)

	head, _, _ := strings.Cut(res.body, "data: ")
	if n := strings.Count(head, ": keepalive\n\n"); n < 2 {
		t.Fatalf("%d keepalives before the first data line, want >= 2:\n%s", n, res.body)
	}
	if strings.Contains(res.body[len(head):], ": keepalive") {
		t.Fatalf("keepalive after the first data line:\n%s", res.body)
	}
	if got := sseContent(t, res.body); got != "late but whole" || !strings.HasSuffix(res.body, "data: [DONE]\n\n") {
		t.Fatalf("completion = %q:\n%s", got, res.body)
	}
	t.Logf("queued >30s stream:\n%s", res.body)
	waitRecord(t, env, ctx, of.JobID, 10*time.Second)
	assertOneRecord(t, env, ctx, of.JobID, "t", "", "live", "", "")
}

// TestWS21_Keepalive_BoundedAndDisconnect: the keepalive stops at the job
// expiry (and the expiry terminal ends the stream), and a harness that
// disconnects while queued fails the job.
func TestWS21_Keepalive_BoundedAndDisconnect(t *testing.T) {
	env := newE2EWith(t, e2eOpts{jobExpiryMS: 2500})
	env.srv.keepalive = 200 * time.Millisecond
	ctx := context.Background()
	fr := ws15Router(t, env, "ws21-kb")

	body := chatBody("pool-text-md", true, "never served")
	ch := harnessAsync(ctx, env, body, nil)
	jobID := nextOffer(t, fr, ctx, 15*time.Second).JobID
	res := waitHarness(t, ch, 15*time.Second)
	n := strings.Count(res.body, ": keepalive\n\n")
	if n < 5 || n > 2500/200 {
		t.Fatalf("%d keepalives, want 5..%d (every 200ms, stopping at the 2.5s expiry)", n, 2500/200)
	}
	assertInterrupted(t, res.body, "job expired")
	t.Logf("%d keepalives, then the expiry terminal", n)
	waitFailed(t, env, ctx, jobID, 10*time.Second)
	assertNoHeldState(t, env, jobID)

	// disconnect while queued
	dctx, cancel := context.WithCancel(ctx)
	ch = harnessAsync(dctx, env, chatBody("pool-text-md", true, "gone early"), nil)
	jobID = nextOffer(t, fr, ctx, 15*time.Second).JobID
	time.Sleep(200 * time.Millisecond)
	cancel()
	<-ch
	waitFailed(t, env, ctx, jobID, 10*time.Second)
	assertOneRecord(t, env, ctx, jobID, "f", poolproto.ErrorClientDisconnected, "live", "", "")
	assertBodyPurged(t, env.dataDir, jobID)
	assertNoHeldState(t, env, jobID)
}

// TestWS21_Ordering_Refusals: every pre-enqueue refusal has the pinned status
// and the format_error_response shape, is sent before any 200 header, and
// leaves no row, no body file, and no canary (the raw model is never logged).
func TestWS21_Ordering_Refusals(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	ws15Router(t, env, "ws21-ref")
	canary := makeCanary40(t)

	big := append([]byte(`{"model":"pool-text-md","messages":[{"role":"user","content":"`+canary),
		bytes.Repeat([]byte("x"), maxDirectBody)...)
	cases := []struct {
		name   string
		authz  string
		body   []byte
		status int
		typ    string
		msg    string
	}{
		{"bad token", "Bearer nope-" + canary, chatBody("pool-text-md", true, canary), 401, "authentication_error", "unauthorized"},
		{"over 4MB", "", big, 413, "invalid_request_error", "exceeds the 4 MB limit"},
		{"not json", "", []byte("not json " + canary), 400, "invalid_request_error", "not a valid chat completion request"},
		{"empty messages", "", []byte(`{"model":"pool-text-md","messages":[],"x":"` + canary + `"}`), 400, "invalid_request_error", "'messages' must be a non-empty array"},
		{"missing model", "", chatBody("", true, canary), 400, "invalid_request_error", "model name is missing from the request"},
		{"concrete model", "", chatBody("llama-"+canary, true, "hi"), 400, "invalid_request_error", "model 'llama-" + canary + "' not found"},
		{"memberless class", "", chatBody("pool-"+canary, true, "hi"), 400, "invalid_request_error", "model is not loaded"},
	}
	for _, c := range cases {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, env.baseURL+"/v1/chat/completions", bytes.NewReader(c.body))
		must(t, err)
		req.Header.Set("Authorization", "Bearer "+env.token)
		if c.authz != "" {
			req.Header.Set("Authorization", c.authz)
		}
		res, err := http.DefaultClient.Do(req)
		must(t, err)
		b, _ := io.ReadAll(res.Body)
		res.Body.Close()
		var e struct {
			Error struct {
				Code          int
				Message, Type string
			} `json:"error"`
		}
		if res.StatusCode != c.status || res.Header.Get("Content-Type") != "application/json" ||
			json.Unmarshal(b, &e) != nil || e.Error.Code != c.status || e.Error.Type != c.typ || e.Error.Message != c.msg && !strings.Contains(e.Error.Message, c.msg) {
			t.Fatalf("%s: %d %s %s, want %d %s %q", c.name, res.StatusCode, res.Header.Get("Content-Type"), truncate(b, 300), c.status, c.typ, c.msg)
		}
		t.Logf("%s -> %d %s", c.name, res.StatusCode, truncate(b, 200))
	}
	n, err := env.db.Count(ctx, "select count(*) from queue_jobs")
	must(t, err)
	if n != 0 {
		t.Fatalf("queue_jobs rows after refusals = %d, want 0", n)
	}
	if entries, err := os.ReadDir(filepath.Join(env.dataDir, "jobs")); err == nil && len(entries) != 0 {
		t.Fatalf("body files staged for refused requests: %v", entries)
	}
	assertCanaryAbsentInLogs(t, env, canary)
	assertCanaryAbsentInDB(t, env, ctx, canary)
	assertCanaryAbsentInDir(t, env.dataDir, canary)
}

// TestWS21_Ordering_StageFailure: a stage failure after the insert
// terminal-fails the row (failed + records row, no phantom pending), drops the
// waiter, and the harness gets the retryable 502.
func TestWS21_Ordering_StageFailure(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	ws15Router(t, env, "ws21-stg")
	must(t, os.WriteFile(filepath.Join(env.dataDir, "jobs"), nil, 0o600)) // the jobs dir cannot be created

	canary := makeCanary40(t)
	res := harnessPost(ctx, env, chatBody("pool-text-md", true, canary), nil)
	must(t, res.err)
	if res.status != http.StatusBadGateway || res.body != `{"error":{"code":502,"message":"pool intake failed (server_busy)","type":"server_error"}}`+"\n" {
		t.Fatalf("stage failure -> %d %s", res.status, res.body)
	}
	jobID := directJobID(t, env, ctx)
	waitFailed(t, env, ctx, jobID, 10*time.Second)
	st, err := env.db.FirstString(ctx, "select status from queue_jobs where id = "+pooldb.UUID(jobID))
	must(t, err)
	if st != "failed" {
		t.Fatalf("job status = %q, want failed (no phantom pending)", st)
	}
	assertOneRecord(t, env, ctx, jobID, "f", poolproto.ErrorOther, "live", "", "")
	assertNoHeldState(t, env, jobID)
	assertCanaryAbsentInLogs(t, env, canary)
	assertCanaryAbsentInDB(t, env, ctx, canary)
	assertCanaryAbsentInDir(t, env.dataDir, canary)
	t.Logf("stage failure -> %d %s; row %s failed, records error_code other", res.status, strings.TrimSpace(res.body), short(jobID))
}

// TestWS21_Ordering_RegisterFailure: Register fails (the dispatcher is down):
// the harness gets the retryable 502, and FailJob fails too, yet the staged
// prompt is purged at once (failDirectIntake purges the body itself, not only
// via the dispatcher). The row is not a phantom pending - the next start
// terminal-fails it coordinator_restart (the dispatcher that writes the
// records row is the one that was down).
func TestWS21_Ordering_RegisterFailure(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	ws15Router(t, env, "ws21-reg")

	dataDir := t.TempDir()
	start := func(logs *syncBuffer) (*Server, string) {
		srv := New(config.Config{DataDir: dataDir}, env.db, dataDir, logs)
		srv.Dispatcher().SetLogger(srv.logf)
		srv.Dispatcher().Start(ctx)
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		must(t, err)
		t.Cleanup(func() { ln.Close() })
		go http.Serve(ln, srv.Handler())
		return srv, "http://" + ln.Addr().String()
	}
	downLogs := &syncBuffer{}
	down, url := start(downLogs)
	must(t, down.Dispatcher().Stop(ctx))

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/v1/chat/completions",
		bytes.NewReader(chatBody("pool-text-md", true, "register fails")))
	must(t, err)
	req.Header.Set("Authorization", "Bearer "+env.token)
	res, err := http.DefaultClient.Do(req)
	must(t, err)
	b, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusBadGateway || !strings.Contains(string(b), "pool intake failed (server_busy)") {
		t.Fatalf("register failure -> %d %s", res.StatusCode, b)
	}
	jobID := directJobID(t, env, ctx)
	// the body was staged (Register is reached only after stageBody), FailJob
	// failed (dispatcher stopped), and still no prompt is left on disk
	if l := downLogs.String(); !strings.Contains(l, "direct: job "+jobID+" register: ") ||
		!strings.Contains(l, "direct: job "+jobID+" fail after register: ") {
		t.Fatalf("want a register failure then a FailJob failure in the logs:\n%s", l)
	}
	assertBodyPurged(t, dataDir, jobID)
	if st, err := env.db.FirstString(ctx, "select status from queue_jobs where id = "+pooldb.UUID(jobID)); err != nil || st != "pending" {
		t.Fatalf("row status before restart = %q (%v), want pending (FailJob could not run)", st, err)
	}

	up, _ := start(&syncBuffer{})
	t.Cleanup(func() { _ = up.Dispatcher().Stop(context.Background()) })
	resumed, failed, err := up.Dispatcher().Reload()
	must(t, err)
	if resumed != 0 || failed != 1 {
		t.Fatalf("reload = (%d, %d), want (0, 1)", resumed, failed)
	}
	waitFailed(t, env, ctx, jobID, 10*time.Second)
	assertOneRecord(t, env, ctx, jobID, "f", "coordinator_restart", "live", "", "")
	assertBodyPurged(t, dataDir, jobID)
	t.Logf("register failure -> %d %s; FailJob failed too, body purged at once (row still pending); next start: row %s failed coordinator_restart",
		res.StatusCode, strings.TrimSpace(string(b)), short(jobID))
}

// TestWS21_Ordering_ConfirmFailure: the insert committed but its confirm
// failed (a DB error): the row is terminal-failed (failed + records row, no
// phantom pending that sweep never expires), the harness gets the retryable
// 502, and a retry with the same X-Request-Id is served as a new job instead
// of 409 duplicate_request until the next restart.
func TestWS21_Ordering_ConfirmFailure(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	fr := ws15Router(t, env, "ws21-cnf")
	var calls atomic.Int32
	env.srv.confirmInsert = func(cctx context.Context, jobID string) (int, error) {
		if calls.Add(1) == 1 {
			return 0, errors.New("injected confirm failure after the insert committed")
		}
		return env.srv.confirmDirectInsert(cctx, jobID)
	}
	canary := makeCanary40(t)
	rid := map[string]string{"X-Request-Id": pooldb.NewUUID()}
	body := chatBody("pool-text-md", true, canary)

	res := harnessPost(ctx, env, body, rid)
	must(t, res.err)
	if res.status != http.StatusBadGateway || res.body != `{"error":{"code":502,"message":"pool intake failed (server_busy)","type":"server_error"}}`+"\n" {
		t.Fatalf("confirm failure -> %d %s", res.status, res.body)
	}
	job1 := directJobID(t, env, ctx)
	waitFailed(t, env, ctx, job1, 10*time.Second)
	st, err := env.db.FirstString(ctx, "select status from queue_jobs where id = "+pooldb.UUID(job1))
	must(t, err)
	if st != "failed" {
		t.Fatalf("job status = %q, want failed (no phantom pending)", st)
	}
	assertOneRecord(t, env, ctx, job1, "f", poolproto.ErrorOther, "live", "", "")
	assertNoHeldState(t, env, job1)
	t.Logf("confirm failure -> %d; row %s failed, records error_code other", res.status, short(job1))

	// the retry with the same request_id: released (the row is terminal), served
	ch := harnessAsync(ctx, env, body, rid)
	of := nextOffer(t, fr, ctx, 15*time.Second)
	if of.JobID == job1 {
		t.Fatal("retry attached to the failed job")
	}
	must(t, fr.AcceptAndServe(ctx, of.JobID, len(body), "", append(childSSE("served"), "data: [DONE]", "")))
	res = waitHarness(t, ch, 15*time.Second)
	if res.status != http.StatusOK || sseContent(t, res.body) != "served" {
		t.Fatalf("retry after the confirm failure -> %d %s", res.status, res.body)
	}
	waitRecord(t, env, ctx, of.JobID, 10*time.Second)
	assertBodyPurged(t, env.dataDir, of.JobID)
	assertCanaryAbsentInLogs(t, env, canary)
	assertCanaryAbsentInDB(t, env, ctx, canary)
	assertCanaryAbsentInDir(t, env.dataDir, canary)
	t.Logf("retry with the same X-Request-Id -> %d, new job %s served", res.status, short(of.JobID))
}

// TestWS21_Ordering_AbortDuringIntake: the harness aborts after the insert
// committed, before the confirm ran. The intake runs on a context the client
// cannot cancel, so the confirm still succeeds, the job is registered, and
// the attached relay sees the disconnect: the row ends failed
// client_disconnected with its body purged, not a phantom pending row.
func TestWS21_Ordering_AbortDuringIntake(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	ws15Router(t, env, "ws21-abort")
	actx, abort := context.WithCancel(ctx)
	inserted := make(chan string, 1)
	env.srv.confirmInsert = func(cctx context.Context, jobID string) (int, error) {
		inserted <- jobID
		abort()
		// let net/http see the disconnect: on the request's own context the
		// confirm would now fail with context canceled
		select {
		case <-cctx.Done():
		case <-time.After(500 * time.Millisecond):
		}
		return env.srv.confirmDirectInsert(cctx, jobID)
	}
	ch := harnessAsync(actx, env, chatBody("pool-text-md", true, "abort mid-intake"), nil)
	var jobID string
	select {
	case jobID = <-inserted:
	case <-time.After(10 * time.Second):
		t.Fatal("the intake never reached the confirm")
	}
	if res := <-ch; res.err == nil {
		t.Fatalf("the aborted harness got a response: %d %s", res.status, res.body)
	}
	waitFailed(t, env, ctx, jobID, 15*time.Second)
	assertOneRecord(t, env, ctx, jobID, "f", poolproto.ErrorClientDisconnected, "live", "", "")
	assertBodyPurged(t, env.dataDir, jobID)
	waitNoHeldState(t, env, jobID, 5*time.Second)
	t.Logf("abort between insert and confirm -> row %s failed client_disconnected, body purged", short(jobID))
}

// waitNoHeldState waits for the handler's deferred cleanup (the waiter is
// dropped when the handler returns, just after the terminal).
func waitNoHeldState(t *testing.T, env *e2eEnv, jobID string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		env.srv.pipesMu.Lock()
		_, pipe := env.srv.pipes[jobID]
		env.srv.pipesMu.Unlock()
		env.srv.waitersMu.Lock()
		_, waiter := env.srv.waiters[jobID]
		env.srv.waitersMu.Unlock()
		if !pipe && !waiter {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("job %s left held state behind (pipe=%v waiter=%v)", jobID, pipe, waiter)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestWS21_CrashWindowSweep: the §10 crash-window canary (§8). A coordinator
// died mid-stage (a direct job's prompt in jobs/<id>.part, never renamed) and
// between terminals and their purges (a body with no row, a body of a failed
// row). The next start's sweep, before Reload, removes all three, so the
// canary is nowhere in the data dir or the logs. It keeps the body of a
// pending router-origin job, which Reload resumes.
func TestWS21_CrashWindowSweep(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	fr := ws15Router(t, env, "ws21-crash")
	userID, err := env.srv.authToken(ctx, env.token)
	must(t, err)
	canary := makeCanary40(t)
	prompt := chatBody("pool-text-md", true, canary)
	jobsDir := filepath.Join(env.dataDir, "jobs")
	must(t, os.MkdirAll(jobsDir, 0o755))
	newRow := func(routerID string) string {
		convKey := sha256hex("crash " + routerID)
		ji := poolproto.JobIntake{RequestID: pooldb.NewUUID(), Tag: "pool-text-md", EstPromptTokens: 10,
			Priority: poolproto.PriorityLive, ConvKey: &convKey}
		jobID := pooldb.NewUUID()
		must(t, env.srv.insertJob(ctx, userID, routerID, ji, jobID))
		return jobID
	}

	// the crash window: the direct job's row is in, its prompt is in .part,
	// and the process died before the rename
	crashed := newRow("")
	partPath := filepath.Join(jobsDir, crashed+".part")
	must(t, os.WriteFile(partPath, prompt, 0o600))
	// died between a terminal and its purge: a body with no row, a body of a
	// failed row
	orphan := pooldb.NewUUID()
	must(t, os.WriteFile(filepath.Join(jobsDir, orphan), prompt, 0o600))
	finished := newRow("")
	must(t, env.db.Exec(ctx, "update queue_jobs set status = 'failed' where id = "+pooldb.UUID(finished)))
	must(t, os.WriteFile(filepath.Join(jobsDir, finished), prompt, 0o600))
	// a queued router-origin job: its body must survive for Reload
	queued := newRow(fr.ID())
	liveBody := []byte("WS21-CRASH-LIVE-BODY")
	must(t, os.WriteFile(filepath.Join(jobsDir, queued), liveBody, 0o600))

	// the restart: a fresh coordinator on the same DB and data dir, via Run
	logs := &syncBuffer{}
	up := New(config.Config{DataDir: env.dataDir}, env.db, env.dataDir, logs)
	rctx, stop := context.WithCancel(ctx)
	ran := make(chan error, 1)
	go func() { ran <- up.Run(rctx, "127.0.0.1:0") }()
	t.Cleanup(func() {
		stop()
		<-ran
		_ = up.Dispatcher().Stop(context.Background())
	})
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(logs.String(), "dispatch: startup reload:") {
		if time.Now().After(deadline) {
			t.Fatalf("the restart never reached its reload:\n%s", logs.String())
		}
		time.Sleep(20 * time.Millisecond)
	}

	for _, p := range []string{partPath, filepath.Join(jobsDir, orphan), filepath.Join(jobsDir, finished)} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("%s survived the restart sweep (%v)", filepath.Base(p), err)
		}
	}
	if b, err := os.ReadFile(filepath.Join(jobsDir, queued)); err != nil || !bytes.Equal(b, liveBody) {
		t.Fatalf("the queued job's body did not survive the sweep: %q %v", b, err)
	}
	assertCanaryAbsentInDir(t, env.dataDir, canary)
	assertCanaryAbsentInDB(t, env, ctx, canary)
	l := logs.String()
	if strings.Contains(l, canary) {
		t.Fatalf("canary in the restarted coordinator's logs:\n%s", l)
	}
	if !strings.Contains(l, "body sweep: removed 1 .part file(s), 2 orphaned body file(s)") ||
		!strings.Contains(l, "dispatch: startup reload: 1 resumed, 1 coordinator_restart") {
		t.Fatalf("want the sweep (1 .part, 2 orphans) then the reload (1 resumed, 1 failed):\n%s", l)
	}
	// the crashed job's row is no phantom pending either: Reload failed it
	waitFailed(t, env, ctx, crashed, 10*time.Second)
	assertOneRecord(t, env, ctx, crashed, "f", "coordinator_restart", "live", "", "")
	t.Logf("restart sweep: .part (canary) + no-row body + failed-row body removed, queued body kept; logs:\n%s", l)
}

// multipartBody is a multipart (file-like) upload carrying reqJSON as its
// first part and trailer as a second part, with the matching Content-Type.
func multipartBody(t *testing.T, reqJSON, trailer []byte) ([]byte, map[string]string) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	h := textproto.MIMEHeader{}
	h.Set("Content-Disposition", `form-data; name="request"; filename="request.json"`)
	h.Set("Content-Type", "application/json")
	p, err := mw.CreatePart(h)
	must(t, err)
	_, err = p.Write(reqJSON)
	must(t, err)
	f, err := mw.CreateFormField("trailer")
	must(t, err)
	_, err = f.Write(trailer)
	must(t, err)
	must(t, mw.Close())
	return buf.Bytes(), map[string]string{"Content-Type": mw.FormDataContentType()}
}

// TestWS21_Multipart: a multipart upload carries the request JSON as its
// first part. (a) It is served: exactly the first part is staged, pulled and
// keyed (conv_key), and the trailing part is drained and discarded. (b) The
// request is drained to EOF, so a queued stream:false harness that
// disconnects (no keepalive write to fail) is detected and fails the job
// client_disconnected. (c) The drain stays under the 4 MB cap: a trailing
// part past it is 413 with no row.
func TestWS21_Multipart(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	fr := ws15Router(t, env, "ws21-mp")

	// (a) served
	reqJSON := chatBody("pool-text-md", false, "multipart hello")
	body, hdr := multipartBody(t, reqJSON, []byte("a trailing part, discarded"))
	ch := harnessAsync(ctx, env, body, hdr)
	of := nextOffer(t, fr, ctx, 15*time.Second)
	if of.ConvKey == nil || *of.ConvKey != sha256hex(string(reqJSON)) {
		t.Fatalf("offer conv_key = %v, want the first part's hash", of.ConvKey)
	}
	blob := `{"object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"mp ok"},"finish_reason":"stop"}]}`
	must(t, fr.AcceptAndServe(ctx, of.JobID, len(reqJSON), "", []string{blob})) // pulled body == the first part
	res := waitHarness(t, ch, 15*time.Second)
	if res.status != http.StatusOK || res.header.Get("Content-Type") != "application/json" || res.body != blob {
		t.Fatalf("multipart -> %d %s %s", res.status, res.header.Get("Content-Type"), res.body)
	}
	waitRecord(t, env, ctx, of.JobID, 10*time.Second)
	assertOneRecord(t, env, ctx, of.JobID, "t", "", "live", "", "")
	assertBodyPurged(t, env.dataDir, of.JobID)
	t.Logf("(a) multipart served: staged %d bytes (the first part of %d), reply %s", len(reqJSON), len(body), res.body)

	// (b) a queued stream:false harness disconnects. The 1 MB trailing part is
	// past the 256 KB net/http discards by itself at the first response write
	// (maxPostHandlerReadBytes), so only the handler's drain reaches EOF.
	dctx, cancel := context.WithCancel(ctx)
	body, hdr = multipartBody(t, chatBody("pool-text-md", false, "multipart gone early"), bytes.Repeat([]byte("t"), 1<<20))
	ch = harnessAsync(dctx, env, body, hdr)
	jobID := nextOffer(t, fr, ctx, 15*time.Second).JobID
	time.Sleep(200 * time.Millisecond)
	start := time.Now()
	cancel()
	<-ch
	waitFailed(t, env, ctx, jobID, 10*time.Second)
	assertOneRecord(t, env, ctx, jobID, "f", poolproto.ErrorClientDisconnected, "live", "", "")
	assertBodyPurged(t, env.dataDir, jobID)
	waitNoHeldState(t, env, jobID, 5*time.Second)
	t.Logf("(b) queued multipart stream:false disconnect -> failed client_disconnected after %s", time.Since(start).Truncate(time.Millisecond))

	// (c) a trailing part past the cap (bounded: an undrained upload would be
	// queued and held, not refused)
	body, hdr = multipartBody(t, chatBody("pool-text-md", false, "small first part"), bytes.Repeat([]byte("x"), maxDirectBody))
	cctx, ccancel := context.WithTimeout(ctx, 15*time.Second)
	defer ccancel()
	res = harnessPost(cctx, env, body, hdr)
	must(t, res.err)
	if res.status != http.StatusRequestEntityTooLarge || !strings.Contains(res.body, "exceeds the 4 MB limit") {
		t.Fatalf("multipart over the cap -> %d %s", res.status, truncate([]byte(res.body), 300))
	}
	n, err := env.db.Count(ctx, "select count(*) from queue_jobs")
	must(t, err)
	if n != 2 {
		t.Fatalf("queue_jobs rows = %d, want 2 (the over-cap upload stages nothing)", n)
	}
	t.Logf("(c) multipart over the cap (%d bytes) -> %d", len(body), res.status)
}

// TestWS21_Ordering_TerminalBeforeAttach: a terminal that lands between
// Register and attach is found by the waiter created before Register and is
// rendered right after attach (no hang), D-C5 message intact.
func TestWS21_Ordering_TerminalBeforeAttach(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	fr := ws15Router(t, env, "ws21-gap")
	fr.Disconnect() // a loaded but unreachable member: the sweep parks, never fails
	userID, err := env.srv.authToken(ctx, env.token)
	must(t, err)

	convKey := sha256hex("gap")
	ji := poolproto.JobIntake{RequestID: pooldb.NewUUID(), Tag: "pool-text-md", EstPromptTokens: 10,
		Priority: poolproto.PriorityLive, ConvKey: &convKey}
	jobID, dup, err := env.srv.insertDirectJob(ctx, userID, ji)
	must(t, err)
	if dup {
		t.Fatal("fresh request_id reported duplicate")
	}
	term, pipe := env.srv.addWaiter(jobID)
	defer env.srv.dropWaiter(jobID)
	defer env.srv.closePipe(jobID)
	must(t, env.srv.stageBody(jobID, []byte(`{"messages":[{"role":"user","content":"gap"}]}`)))
	must(t, env.srv.Dispatcher().Register(jobID))
	const d5 = "request exceeds the available context size on every candidate of class pool-text-md (D-C5)"
	must(t, env.srv.Dispatcher().FailJob(jobID, "pre_token", d5))

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	done := make(chan struct{})
	go func() { env.srv.relayDirect(rec, req, jobID, true, term, pipe); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("attach after the terminal hangs")
	}
	assertInterrupted(t, rec.Body.String(), "exceeds the available context size")
	assertOneRecord(t, env, ctx, jobID, "f", "pre_token", "live", "", "")
	assertBodyPurged(t, env.dataDir, jobID)
	t.Logf("terminal before attach, rendered after attach:\n%s", rec.Body.String())
}

// TestWS21_Dedupe_StatusFiltered: a re-sent request_id (X-Request-Id) against
// an active job is refused 409 duplicate_request (no second socket on the
// live job); once that job failed, the same request_id is served as a new job.
func TestWS21_Dedupe_StatusFiltered(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	fr := ws15Router(t, env, "ws21-dup")
	rid := map[string]string{"X-Request-Id": pooldb.NewUUID()}
	body := chatBody("pool-text-md", true, "retry me")

	actx, cancel := context.WithCancel(ctx)
	first := harnessAsync(actx, env, body, rid)
	job1 := nextOffer(t, fr, ctx, 15*time.Second).JobID

	res := harnessPost(ctx, env, body, rid)
	if res.status != http.StatusConflict ||
		res.body != `{"error":{"code":409,"message":"duplicate request already accepted","type":"duplicate_request"}}`+"\n" {
		t.Fatalf("re-send against the active job -> %d %s", res.status, res.body)
	}
	t.Logf("re-send while active -> %d %s", res.status, strings.TrimSpace(res.body))

	cancel()
	<-first
	waitFailed(t, env, ctx, job1, 10*time.Second)

	second := harnessAsync(ctx, env, body, rid)
	job2 := nextOffer(t, fr, ctx, 15*time.Second).JobID
	if job2 == job1 {
		t.Fatal("re-send after failure attached to the failed job")
	}
	must(t, fr.AcceptAndServe(ctx, job2, len(body), "", append(childSSE("served"), "data: [DONE]", "")))
	res = waitHarness(t, second, 15*time.Second)
	if res.status != http.StatusOK || sseContent(t, res.body) != "served" {
		t.Fatalf("re-send after failure -> %d %s", res.status, res.body)
	}
	rows, err := env.db.Query(ctx, fmt.Sprintf(
		"select id, status, coalesce(request_id::text, '') from queue_jobs where id in (%s, %s) order by created_at",
		pooldb.UUID(job1), pooldb.UUID(job2)))
	must(t, err)
	want := []string{job1 + ",failed,", job2 + ",done," + rid["X-Request-Id"]}
	if len(rows) != 2 || rows[0] != want[0] || rows[1] != want[1] {
		t.Fatalf("rows = %v, want %v", rows, want)
	}
	t.Logf("re-send after failure -> new job %s served; rows %v", short(job2), rows)
}

// TestWS21_Continuity_ConvKeyGolden: the direct-intake conv_key is the fork's
// pool_conv_key (sha256 hex of the first 8192 body bytes; the golden is
// coreutils `head -c 8192 | sha256sum`), so a direct turn continues the
// router-fed turn of the same conversation: same conv_key on the offer, warm
// (skip) to the member that served it.
func TestWS21_Continuity_ConvKeyGolden(t *testing.T) {
	const golden = "6d520aeed5f575eeb5db17bb820e1a910137059ca3f55445977e1a9d3525b64e"
	env := newE2E(t)
	ctx := context.Background()
	frA := NewFakeRouter(env.baseURL, env.token, "ws21-ca", "ws21-ca")
	frA.LoadModel("md-a", []string{"pool-text-md"}, 32768, 1, 1, poolproto.ModelLoaded) // busy origin
	must(t, frA.Connect(ctx))
	frB := ws15Router(t, env, "ws21-cb")

	prefix := `{"messages":[{"content":"` + strings.Repeat("s", 9000) + `","role":"system"},`
	turn1 := []byte(prefix + `{"content":"turn one","role":"user"}],"model":"pool-text-md","stream":true}`)
	turn2 := []byte(prefix + `{"content":"one","role":"assistant"},{"content":"turn two","role":"user"}],"model":"pool-text-md","stream":true}`)

	// the router-fed turn: the fork sends pool_conv_key(turn1) = the golden
	ck := golden
	job1, err := frA.Intake(ctx, pooldb.NewUUID(), "pool-text-md", len(turn1)/4, 0, &ck, turn1)
	must(t, err)
	of := nextOffer(t, frB, ctx, 15*time.Second)
	must(t, frB.AcceptAndServe(ctx, job1, len(turn1), golden, append(childSSE("one"), "data: [DONE]", "")))
	waitRecord(t, env, ctx, job1, 10*time.Second)
	waitContinuity(t, env, ctx, golden, 10*time.Second)

	// the direct turn of the same conversation
	ch := harnessAsync(ctx, env, turn2, nil)
	of = nextOffer(t, frB, ctx, 15*time.Second)
	if of.ConvKey == nil || *of.ConvKey != golden || of.Source != poolproto.SourceSkip {
		t.Fatalf("direct-turn offer conv_key=%v source=%s, want %s skip", of.ConvKey, of.Source, golden)
	}
	must(t, frB.AcceptAndServe(ctx, of.JobID, len(turn2), golden, append(childSSE("two"), "data: [DONE]", "")))
	res := waitHarness(t, ch, 15*time.Second)
	if sseContent(t, res.body) != "two" {
		t.Fatalf("direct turn -> %s", res.body)
	}
	t.Logf("router-fed job %s and direct job %s share conv_key %s (offer source %s)",
		short(job1), short(of.JobID), golden, of.Source)
}

// TestWS21_RouterOrigin_PushReadError: the push read-error path is shared:
// for a router-origin job it now fails the job at once (error envelope on
// the origin's subscribe, then its held GET closes), well before the running
// cap (60s here), with one records row and no pipe left.
func TestWS21_RouterOrigin_PushReadError(t *testing.T) {
	env := newE2EWith(t, e2eOpts{runningCapMS: 60000})
	ctx := context.Background()
	frA := NewFakeRouter(env.baseURL, env.token, "ws21-ra", "ws21-ra")
	frA.LoadModel("md-a", []string{"pool-text-md"}, 32768, 1, 1, poolproto.ModelLoaded)
	must(t, frA.Connect(ctx))
	frB := NewFakeRouter(env.baseURL, env.token, "ws21-rb", "ws21-rb")
	frB.LoadModel("md-b", []string{"pool-text-md"}, 131072, 2, 0, poolproto.ModelLoaded)
	must(t, frB.Connect(ctx))

	body := []byte(`WS21-RO-BODY-` + strings.Repeat("x", 2048))
	jobID, err := frA.Intake(ctx, pooldb.NewUUID(), "pool-text-md", 128, 4096, nil, body)
	must(t, err)
	rg, err := frA.OpenResponseGet(ctx, jobID)
	must(t, err)
	if of := nextOffer(t, frB, ctx, 15*time.Second); of.JobID != jobID {
		t.Fatalf("offer for %s, want %s", of.JobID, jobID)
	}
	start := time.Now()
	must(t, frB.AcceptAndDieMidPush(ctx, jobID, len(body), "", []string{`{"choices":[{"delta":{"content":"ro-1"}}]}`, "x"}))
	select {
	case <-rg.Lines():
	case <-time.After(10 * time.Second):
		t.Fatal("the push never started")
	}
	select {
	case <-rg.Done():
	case <-time.After(15 * time.Second):
		t.Fatal("the origin's relay stayed open after the push read error")
	}
	closedAfter := time.Since(start)
	ev, err := frA.NextEvent(ctx, 10*time.Second)
	must(t, err)
	var rep poolproto.ErrorReport
	must(t, json.Unmarshal(ev.Payload, &rep))
	if ev.Type != poolproto.TypeError || rep.JobID != jobID || rep.Code != poolproto.ErrorOther ||
		!strings.Contains(rep.Message, "response push broke mid-stream") {
		t.Fatalf("origin envelope = %s %+v", ev.Type, rep)
	}
	waitFailed(t, env, ctx, jobID, 10*time.Second)
	assertOneRecord(t, env, ctx, jobID, "f", poolproto.ErrorOther, "live", "", "")
	env.srv.pipesMu.Lock()
	n := len(env.srv.pipes)
	env.srv.pipesMu.Unlock()
	if n != 0 {
		t.Fatalf("relay pipes left: %d", n)
	}
	t.Logf("router-origin push read error: origin relay closed after %s (cap 60s), envelope %s %q",
		closedAfter.Truncate(time.Millisecond), rep.Code, rep.Message)
}
