package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"pool-coordinator/internal/pooldb"
	"pool-coordinator/protocol/go/poolproto"
)

// rawPoolReq makes a raw pool request with an explicit token and router id, so
// the ownership tests can pair one user's token with a foreign router id.
func rawPoolReq(t *testing.T, baseURL, token, routerID, method, path string, body []byte) int {
	t.Helper()
	var req *http.Request
	var err error
	if body != nil {
		req, err = http.NewRequest(method, baseURL+path, bytes.NewReader(body))
	} else {
		req, err = http.NewRequest(method, baseURL+path, nil)
	}
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Pool-Router-Id", routerID)
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

// assertNoOffer fails if a work_offer reaches fr within dur - the proof that a
// member with a slot already spoken for is NOT offered a second job.
func assertNoOffer(t *testing.T, fr *FakeRouter, ctx context.Context, dur time.Duration) {
	t.Helper()
	deadline := time.Now().Add(dur)
	for time.Now().Before(deadline) {
		ev, err := fr.NextEvent(ctx, time.Until(deadline))
		if err != nil {
			return // timed out with no offer: pass
		}
		if ev.Type == poolproto.TypeWorkOffer {
			t.Fatalf("unexpected work_offer while a job was in flight (over-offer)")
		}
	}
}

// TestWS22_Spread_LoadDominates: the freer member is picked even when the
// busier one is far faster (spread-first: load dominates speed, owner decision
// 2026-12-02). fr-a is 2/3 busy at ~100 t/s; fr-b is 1/2 busy at ~10 t/s.
func TestWS22_Spread_LoadDominates(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	frA := NewFakeRouter(env.baseURL, env.token, "fr-a", "fake-a") // 2/3 busy, fast
	frA.LoadModel("m-a", []string{"pool-text-md"}, 32768, 3, 2, poolproto.ModelLoaded)
	must(t, frA.Connect(ctx))
	must(t, frA.PostCapacity(ctx, []poolproto.ModelEntry{{
		ModelID: "m-a", Tags: []string{"pool-text-md"},
		NCtx: 32768, NSlots: 3, BusySlots: 2, Status: poolproto.ModelLoaded, VramMB: intPtr(16000),
	}}))
	frB := NewFakeRouter(env.baseURL, env.token, "fr-b", "fake-b") // 1/2 busy, slow
	frB.LoadModel("m-b", []string{"pool-text-md"}, 32768, 2, 1, poolproto.ModelLoaded)
	must(t, frB.Connect(ctx))
	must(t, frB.PostCapacity(ctx, []poolproto.ModelEntry{{
		ModelID: "m-b", Tags: []string{"pool-text-md"},
		NCtx: 32768, NSlots: 2, BusySlots: 1, Status: poolproto.ModelLoaded, VramMB: intPtr(16000),
	}}))
	// Per-router measured speeds: fr-a fast, fr-b slow.
	must(t, env.db.Exec(ctx, fmt.Sprintf(`
insert into records (job_id, router_id, model_id, response_tokens, t_service_ms, ok)
values (%s, %s, 'm-a', 200, 2000, true),
       (%s, %s, 'm-a', 190, 1900, true),
       (%s, %s, 'm-b', 100, 10000, true),
       (%s, %s, 'm-b', 95, 9500, true)`,
		pooldb.UUID(pooldb.NewUUID()), pooldb.UUID(frA.ID()), pooldb.UUID(pooldb.NewUUID()), pooldb.UUID(frA.ID()),
		pooldb.UUID(pooldb.NewUUID()), pooldb.UUID(frB.ID()), pooldb.UUID(pooldb.NewUUID()), pooldb.UUID(frB.ID()))))

	body := []byte(`WS22-LOADDOM-` + strings.Repeat("l", 512))
	jobID, err := frA.Intake(ctx, pooldb.NewUUID(), "pool-text-md", 128, 4096, nil, body)
	must(t, err)

	// The freer member (fr-b) is offered first, even though fr-a is ~10x faster.
	of := nextOffer(t, frB, ctx, 15*time.Second)
	if of.JobID != jobID {
		t.Fatalf("offer job = %s, want %s", of.JobID, jobID)
	}
	must(t, frB.AcceptAndServe(ctx, of.JobID, len(body), "",
		[]string{`{"choices":[{"delta":{"content":"ld"}}]}`, "data: [DONE]"}))
	waitRecord(t, env, ctx, jobID, 15*time.Second)
	if got := servedByRouterID(t, env, ctx, jobID); got != frB.ID() {
		t.Fatalf("served by %s, want the freer member %s (load dominates speed)", got, frB.ID())
	}
}

// TestWS22_Spread_Burst: two free parallel-1 members, two concurrent jobs - the
// spread must land one job on each member, not both on one.
func TestWS22_Spread_Burst(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	frA := NewFakeRouter(env.baseURL, env.token, "fr-a", "fake-a")
	frA.LoadModel("m-a", []string{"pool-text-md"}, 32768, 1, 0, poolproto.ModelLoaded)
	must(t, frA.Connect(ctx))
	must(t, frA.PostCapacity(ctx, []poolproto.ModelEntry{{
		ModelID: "m-a", Tags: []string{"pool-text-md"},
		NCtx: 32768, NSlots: 1, BusySlots: 0, Status: poolproto.ModelLoaded, VramMB: intPtr(16000),
	}}))
	frB := NewFakeRouter(env.baseURL, env.token, "fr-b", "fake-b")
	frB.LoadModel("m-b", []string{"pool-text-md"}, 32768, 1, 0, poolproto.ModelLoaded)
	must(t, frB.Connect(ctx))
	must(t, frB.PostCapacity(ctx, []poolproto.ModelEntry{{
		ModelID: "m-b", Tags: []string{"pool-text-md"},
		NCtx: 32768, NSlots: 1, BusySlots: 0, Status: poolproto.ModelLoaded, VramMB: intPtr(16000),
	}}))

	body1 := []byte(`WS22-BURST-1-` + strings.Repeat("b", 512))
	body2 := []byte(`WS22-BURST-2-` + strings.Repeat("c", 512))
	job1, err := frA.Intake(ctx, pooldb.NewUUID(), "pool-text-md", 128, 4096, nil, body1)
	must(t, err)
	job2, err := frA.Intake(ctx, pooldb.NewUUID(), "pool-text-md", 128, 4096, nil, body2)
	must(t, err)

	// Each member receives exactly one offer, and together they are the two
	// distinct jobs (no member gets both).
	ofA := nextOffer(t, frA, ctx, 15*time.Second)
	ofB := nextOffer(t, frB, ctx, 15*time.Second)
	if ofA.JobID == ofB.JobID {
		t.Fatalf("both members offered the same job %s (no spread)", ofA.JobID)
	}
	got := map[string]bool{ofA.JobID: true, ofB.JobID: true}
	if !got[job1] || !got[job2] {
		t.Fatalf("offers = {%s, %s}, want the two distinct jobs {%s, %s}",
			ofA.JobID, ofB.JobID, job1, job2)
	}
	must(t, frA.AcceptAndServe(ctx, ofA.JobID, len(body1), "",
		[]string{`{"choices":[{"delta":{"content":"b"}}]}`, "data: [DONE]"}))
	must(t, frB.AcceptAndServe(ctx, ofB.JobID, len(body2), "",
		[]string{`{"choices":[{"delta":{"content":"c"}}]}`, "data: [DONE]"}))
	waitRecord(t, env, ctx, job1, 15*time.Second)
	waitRecord(t, env, ctx, job2, 15*time.Second)
	if servedByRouterID(t, env, ctx, job1) == servedByRouterID(t, env, ctx, job2) {
		t.Fatalf("both jobs served by the same router (no spread)")
	}
}

// TestWS22_NoOveroffer: one parallel-1 member, two jobs. The member must be
// offered only the first job; the second stays parked (effective_busy already
// counts the in-flight job, so no second offer lands before a capacity event).
func TestWS22_NoOveroffer(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	frA := NewFakeRouter(env.baseURL, env.token, "fr-a", "fake-a")
	frA.LoadModel("m-a", []string{"pool-text-md"}, 32768, 1, 0, poolproto.ModelLoaded)
	must(t, frA.Connect(ctx))
	must(t, frA.PostCapacity(ctx, []poolproto.ModelEntry{{
		ModelID: "m-a", Tags: []string{"pool-text-md"},
		NCtx: 32768, NSlots: 1, BusySlots: 0, Status: poolproto.ModelLoaded, VramMB: intPtr(16000),
	}}))

	body1 := []byte(`WS22-NOOVER-1-` + strings.Repeat("n", 512))
	body2 := []byte(`WS22-NOOVER-2-` + strings.Repeat("m", 512))
	job1, err := frA.Intake(ctx, pooldb.NewUUID(), "pool-text-md", 128, 4096, nil, body1)
	must(t, err)
	// First job offered to the only member. It is now stOffered: its slot is
	// spoken for, but the fork has not yet bumped busy_slots (it does that only
	// when the job starts serving) - this is the accept window the coordinator
	// must cover itself.
	of1 := nextOffer(t, frA, ctx, 15*time.Second)
	if of1.JobID != job1 {
		t.Fatalf("first offer job = %s, want %s", of1.JobID, job1)
	}

	// Second job, in before any capacity event: effective_busy =
	// busy_slots(0) + pendingOffers(1) = 1 >= n_slots(1), so the member must
	// NOT be offered a second job.
	job2, err := frA.Intake(ctx, pooldb.NewUUID(), "pool-text-md", 128, 4096, nil, body2)
	must(t, err)
	assertNoOffer(t, frA, ctx, 3*time.Second)
	if st, err := env.db.FirstString(ctx, "select status from queue_jobs where id = "+pooldb.UUID(job2)); err == nil && st != "pending" {
		t.Fatalf("job2 status = %q, want pending (parked, not over-offered)", st)
	}

	// Resolve job1 (the slot frees when it finishes; busy_slots was never bumped
	// in the fake, so it is already 0) - job2 must now be offered.
	must(t, frA.AcceptAndServe(ctx, job1, len(body1), "",
		[]string{`{"choices":[{"delta":{"content":"n"}}]}`, "data: [DONE]"}))
	waitRecord(t, env, ctx, job1, 15*time.Second)
	of2 := nextOffer(t, frA, ctx, 15*time.Second)
	if of2.JobID != job2 {
		t.Fatalf("after job1 resolved, offer = %s, want the parked job2 %s", of2.JobID, job2)
	}
	must(t, frA.AcceptAndServe(ctx, job2, len(body2), "",
		[]string{`{"choices":[{"delta":{"content":"m"}}]}`, "data: [DONE]"}))
	waitRecord(t, env, ctx, job2, 15*time.Second)
}

// TestWS22_NoOveroffer_RunningGap: the slot is held even in the window AFTER
// the body pull but BEFORE the fork's req_count bump lands in busy_slots. The
// coordinator marks the job stRunning on the body pull; the fork bumps
// req_count a little later, in proxy_request, and reports it asynchronously.
// effective busy must count the coordinator's own running job, not just the
// reported busy_slots (which is still 0 here).
func TestWS22_NoOveroffer_RunningGap(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	frA := NewFakeRouter(env.baseURL, env.token, "fr-a", "fake-a")
	frA.LoadModel("m-a", []string{"pool-text-md"}, 32768, 1, 0, poolproto.ModelLoaded)
	must(t, frA.Connect(ctx))
	must(t, frA.PostCapacity(ctx, []poolproto.ModelEntry{{
		ModelID: "m-a", Tags: []string{"pool-text-md"},
		NCtx: 32768, NSlots: 1, BusySlots: 0, Status: poolproto.ModelLoaded, VramMB: intPtr(16000),
	}}))

	body1 := []byte(`WS22-RUNNING-1-` + strings.Repeat("n", 512))
	body2 := []byte(`WS22-RUNNING-2-` + strings.Repeat("m", 512))
	job1, err := frA.Intake(ctx, pooldb.NewUUID(), "pool-text-md", 128, 4096, nil, body1)
	must(t, err)
	of1 := nextOffer(t, frA, ctx, 15*time.Second)
	if of1.JobID != job1 {
		t.Fatalf("first offer job = %s, want %s", of1.JobID, job1)
	}
	// Accept + pull the body (stRunning) but report NO capacity event: busy_slots
	// stays 0, so only the coordinator's own count can hold the slot.
	must(t, frA.AcceptAndHold(ctx, job1))

	job2, err := frA.Intake(ctx, pooldb.NewUUID(), "pool-text-md", 128, 4096, nil, body2)
	must(t, err)
	assertNoOffer(t, frA, ctx, 3*time.Second)
	if st, err := env.db.FirstString(ctx, "select status from queue_jobs where id = "+pooldb.UUID(job2)); err == nil && st != "pending" {
		t.Fatalf("job2 status = %q, want pending (running-gap over-offer)", st)
	}
}

// TestWS22_CrossModel_SameRouter: router1 hosts two models on different GPUs
// (the 27B and the 4B), each parallel-1. One model's in-flight job must not
// block the other model on the same router - effective busy is per
// (router, model), not per router. Under a per-router count the second model's
// job would be parked while its GPU is idle.
func TestWS22_CrossModel_SameRouter(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	frA := NewFakeRouter(env.baseURL, env.token, "fr-a", "fake-a")
	frA.LoadModel("m-md", []string{"pool-text-md"}, 32768, 1, 0, poolproto.ModelLoaded)
	frA.LoadModel("m-xs", []string{"pool-image-text-xs"}, 32768, 1, 0, poolproto.ModelLoaded)
	must(t, frA.Connect(ctx))
	must(t, frA.PostCapacity(ctx, []poolproto.ModelEntry{{
		ModelID: "m-md", Tags: []string{"pool-text-md"}, NCtx: 32768, NSlots: 1, BusySlots: 0, Status: poolproto.ModelLoaded, VramMB: intPtr(16000),
	}, {
		ModelID: "m-xs", Tags: []string{"pool-image-text-xs"}, NCtx: 32768, NSlots: 1, BusySlots: 0, Status: poolproto.ModelLoaded, VramMB: intPtr(4000),
	}}))

	bodyMD := []byte(`WS22-XMODEL-MD-` + strings.Repeat("a", 512))
	bodyXS := []byte(`WS22-XMODEL-XS-` + strings.Repeat("b", 512))
	jobMD, err := frA.Intake(ctx, pooldb.NewUUID(), "pool-text-md", 128, 4096, nil, bodyMD)
	must(t, err)
	// Offer jobMD and leave it in flight (stOffered): its slot is spoken for, but
	// on the other model (m-md), not m-xs.
	ofMD := nextOffer(t, frA, ctx, 15*time.Second)
	if ofMD.JobID != jobMD {
		t.Fatalf("md offer job = %s, want %s", ofMD.JobID, jobMD)
	}

	// The other model on the same router is offered its job - its GPU is idle.
	// Under a per-router count (jobMD's offer) this would be parked.
	jobXS, err := frA.Intake(ctx, pooldb.NewUUID(), "pool-image-text-xs", 128, 4096, nil, bodyXS)
	must(t, err)
	ofXS := nextOffer(t, frA, ctx, 15*time.Second)
	if ofXS.JobID != jobXS {
		t.Fatalf("xs offer job = %s, want the cross-model job %s (blocked by the other model)", ofXS.JobID, jobXS)
	}
	_ = ofMD
}

// TestWS22_Members: GET /pool/classes carries a members[] array per class with
// router_name, model_id, busy_slots, n_slots - and NO router_id.
func TestWS22_Members(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	frA := NewFakeRouter(env.baseURL, env.token, "fr-a", "fake-a")
	frA.LoadModel("m-a", []string{"pool-text-md"}, 32768, 3, 1, poolproto.ModelLoaded)
	must(t, frA.Connect(ctx))
	must(t, frA.PostCapacity(ctx, []poolproto.ModelEntry{{
		ModelID: "m-a", Tags: []string{"pool-text-md"},
		NCtx: 32768, NSlots: 3, BusySlots: 1, Status: poolproto.ModelLoaded, VramMB: intPtr(16000),
	}}))

	req, _ := http.NewRequest("GET", env.baseURL+"/pool/classes", nil)
	req.Header.Set("Authorization", "Bearer "+env.token)
	resp, err := http.DefaultClient.Do(req)
	must(t, err)
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var out map[string]any
	must(t, json.NewDecoder(resp.Body).Decode(&out))
	classes, _ := out["classes"].([]any)
	var found bool
	for _, c := range classes {
		cm := c.(map[string]any)
		if cm["tag"] != "pool-text-md" {
			continue
		}
		found = true
		members, _ := cm["members"].([]any)
		if len(members) != 1 {
			t.Fatalf("members = %v, want 1", members)
		}
		m := members[0].(map[string]any)
		if rn, _ := m["router_name"].(string); rn == "" {
			t.Errorf("router_name empty")
		}
		if m["model_id"] != "m-a" {
			t.Errorf("model_id = %v, want m-a", m["model_id"])
		}
		if int(m["busy_slots"].(float64)) != 1 {
			t.Errorf("busy_slots = %v, want 1", m["busy_slots"])
		}
		if int(m["n_slots"].(float64)) != 3 {
			t.Errorf("n_slots = %v, want 3", m["n_slots"])
		}
		if _, ok := m["router_id"]; ok {
			t.Errorf("members must not leak router_id")
		}
	}
	if !found {
		t.Fatal("pool-text-md not in classes")
	}
}

// TestWS22_Ownership (A-sec): a member holding a FOREIGN router's id is refused
// on the pool endpoints that touch another user's job - body GET, response PUT,
// and intake - while the router's own owner is allowed.
func TestWS22_Ownership(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	// Second user + token.
	uid2 := pooldb.NewUUID()
	must(t, env.db.Exec(ctx, fmt.Sprintf(`
insert into users (id, email, display_name, role, status, activated_at)
values (%s, 'user2', 'user2', 'member', 'active', now());
insert into user_tokens (id, user_id, name, token_hash)
values (gen_random_uuid(), %s, 'default', %s)`,
		pooldb.UUID(uid2), pooldb.UUID(uid2), pooldb.S(sha256hex("user2tok")))))
	token2 := "user2tok"

	// R1 owned by admin (env.token); R2 owned by user2. R2 is in a different
	// class so R1 is the sole pool-text-md member and the job is served by R1.
	r1 := NewFakeRouter(env.baseURL, env.token, "fr-r1", "fake-r1")
	r1.LoadModel("m-1", []string{"pool-text-md"}, 32768, 1, 0, poolproto.ModelLoaded)
	must(t, r1.Connect(ctx))
	must(t, r1.PostCapacity(ctx, []poolproto.ModelEntry{{
		ModelID: "m-1", Tags: []string{"pool-text-md"},
		NCtx: 32768, NSlots: 1, BusySlots: 0, Status: poolproto.ModelLoaded, VramMB: intPtr(16000),
	}}))
	r2 := NewFakeRouter(env.baseURL, token2, "fr-r2", "fake-r2")
	r2.LoadModel("m-2", []string{"pool-text-xs"}, 32768, 1, 0, poolproto.ModelLoaded)
	must(t, r2.Connect(ctx))
	must(t, r2.PostCapacity(ctx, []poolproto.ModelEntry{{
		ModelID: "m-2", Tags: []string{"pool-text-xs"},
		NCtx: 32768, NSlots: 1, BusySlots: 0, Status: poolproto.ModelLoaded, VramMB: intPtr(16000),
	}}))

	// A job served by R1 (admin's router); hold it in flight so the body stays
	// staged.
	body := []byte(`WS22-OWN-` + strings.Repeat("o", 512))
	jobID, err := r1.Intake(ctx, pooldb.NewUUID(), "pool-text-md", 128, 4096, nil, body)
	must(t, err)
	of := nextOffer(t, r1, ctx, 15*time.Second)
	must(t, r1.AcceptAndHold(ctx, of.JobID))

	// The owner (admin) may read the body with its own router id.
	if st := rawPoolReq(t, env.baseURL, env.token, r1.ID(), "GET", "/pool/jobs/"+of.JobID+"/body", nil); st != 200 {
		t.Fatalf("owner body GET = %d, want 200", st)
	}
	// user2 (owns R2, not R1) is refused on every pool endpoint using R1.
	if st := rawPoolReq(t, env.baseURL, token2, r1.ID(), "GET", "/pool/jobs/"+of.JobID+"/body", nil); st != http.StatusForbidden {
		t.Errorf("user2 body GET (foreign router) = %d, want 403", st)
	}
	if st := rawPoolReq(t, env.baseURL, token2, r1.ID(), "PUT", "/pool/jobs/"+of.JobID+"/response", []byte(`{"x":1}`)); st != http.StatusForbidden {
		t.Errorf("user2 response PUT (foreign router) = %d, want 403", st)
	}
	if st := rawPoolReq(t, env.baseURL, token2, r1.ID(), "POST", "/pool/jobs", []byte(`{}`)); st != http.StatusForbidden {
		t.Errorf("user2 intake (foreign router) = %d, want 403", st)
	}
	// A VALID intake (so it would insert a row if the gate were broken), with a
	// foreign router id: 403 and no row for the foreign user. The 403 status
	// alone cannot prove the gate - the handler writes it before the check - so
	// the no-row side effect is the real assertion (F6).
	reqID := pooldb.NewUUID()
	validIntake := `{"request_id":"` + reqID + `","tag":"pool-text-md","est_prompt_tokens":128,"est_ctx_needed":4096,"priority":"live"}`
	if st := rawPoolReq(t, env.baseURL, token2, r1.ID(), "POST", "/pool/jobs", []byte(validIntake)); st != http.StatusForbidden {
		t.Errorf("user2 valid intake (foreign router) = %d, want 403", st)
	}
	if n, err := env.db.Count(ctx, "select count(*) from queue_jobs where user_id = "+pooldb.UUID(uid2)); err == nil && n != 0 {
		t.Errorf("user2 has %d intake rows after a refused foreign intake, want 0", n)
	}
	// body PUT and subscribe - the two remaining sites where the ownership gate
	// was added. Subscribe is the worst hole: it would take over the real
	// router's offer stream. Both must 403 for a foreign router id.
	if st := rawPoolReq(t, env.baseURL, token2, r1.ID(), "PUT", "/pool/jobs/"+of.JobID+"/body", body); st != http.StatusForbidden {
		t.Errorf("user2 body PUT (foreign router) = %d, want 403", st)
	}
	if st := rawPoolReq(t, env.baseURL, token2, r1.ID(), "GET", "/pool/subscribe", nil); st != http.StatusForbidden {
		t.Errorf("user2 subscribe (foreign router) = %d, want 403", st)
	}
	_ = jobID
}
