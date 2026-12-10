package server

// WS-27: the portal chat UI's completion surface. POST /portal/chat/completions
// authenticates with the pool_session cookie (the logged-in portal user), not a
// bearer token, and reuses the identical job/relay logic as the bearer
// /v1/chat/completions surface. A streamed completion reaches the session
// client end to end; without a session the route is 401 and stages nothing.

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"pool-coordinator/internal/pooldb"
)

// portalChatPost POSTs a chat-completions body to the portal completion route,
// optionally carrying the session cookie.
func portalChatPost(ctx context.Context, baseURL, cookie string, body []byte) harnessResult {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/portal/chat/completions", bytes.NewReader(body))
	if err != nil {
		return harnessResult{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	if cookie != "" {
		req.Header.Set("Cookie", "pool_session="+cookie)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return harnessResult{err: err}
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	return harnessResult{status: res.StatusCode, header: res.Header, body: string(b), err: err}
}

// TestWS27_PortalChat_SessionServed: a logged-in portal user gets a streamed
// completion from a FakeRouter member through the session route, byte for byte
// as the bearer surface relays it. The job is coordinator-origin.
func TestWS27_PortalChat_SessionServed(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	fr := ws15Router(t, env, "ws27-chat")

	status, cookie := portalLogin(t, env.baseURL, "admin")
	if status != http.StatusOK || cookie == "" {
		t.Fatalf("portal login -> %d (cookie %q)", status, cookie)
	}

	body := chatBody("pool-text-md", true, "portal chat says hello")
	ch := make(chan harnessResult, 1)
	go func() { ch <- portalChatPost(ctx, env.baseURL, cookie, body) }()

	of := nextOffer(t, fr, ctx, 15*time.Second)
	lines := append(childSSE("Hello", " from portal"), "data: [DONE]", "")
	must(t, fr.AcceptAndServe(ctx, of.JobID, len(body), "", lines))
	res := waitHarness(t, ch, 15*time.Second)

	if res.status != http.StatusOK || res.header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("status %d, content-type %q", res.status, res.header.Get("Content-Type"))
	}
	if got := sseContent(t, res.body); got != "Hello from portal" {
		t.Fatalf("content = %q, body:\n%s", got, res.body)
	}
	rows, err := env.db.Query(ctx, "select originating_router_id is null from queue_jobs where id = "+pooldb.UUID(of.JobID))
	must(t, err)
	if len(rows) != 1 || rows[0] != "t" {
		t.Fatalf("queue_jobs row = %v, want coordinator-origin", rows)
	}
	waitRecord(t, env, ctx, of.JobID, 10*time.Second)
	t.Logf("portal chat served: %d bytes, job %s", len(res.body), short(of.JobID))
}

// TestWS27_PortalChat_NoSession401: without a session cookie the route is 401
// and no job is staged.
func TestWS27_PortalChat_NoSession401(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	ws15Router(t, env, "ws27-noauth")

	res := portalChatPost(ctx, env.baseURL, "", chatBody("pool-text-md", true, "no session"))
	if res.status != http.StatusUnauthorized {
		t.Fatalf("no-session chat -> %d %s", res.status, res.body)
	}
	n, err := env.db.Count(ctx, "select count(*) from queue_jobs")
	must(t, err)
	if n != 0 {
		t.Fatalf("queue_jobs rows after a sessionless chat = %d, want 0", n)
	}
	t.Logf("no-session chat -> %d, no job row", res.status)
}