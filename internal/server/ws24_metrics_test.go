package server

// WS-24 (design B4): the coordinator ingests the member router's metrics snapshot.
// Covers: a valid payload is stored (latest + history); a canary extra field is
// rejected without leaking into the log; a malformed body is rejected; the opt-out
// signal deletes both tables' rows.

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"pool-coordinator/internal/pooldb"
	"pool-coordinator/protocol/go/poolproto"
)

func TestWS24_MetricsIngest(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()

	frA := NewFakeRouter(env.baseURL, env.token, "fr-metrics", "fake-metrics")
	frA.LoadModel("Qwen3.8-27B-Q4_K_M", []string{"pool-text-md"}, 262144, 1, 0, poolproto.ModelLoaded)
	must(t, frA.Connect(ctx))
	defer frA.Disconnect()
	rid := frA.ID()

	// 1. a valid payload is accepted and stored (latest + one history row)
	valid := fmt.Sprintf(`{"router_id":"%s","enabled":true,"updated_at":"2026-12-04T22:00:00Z",
		"cpu":{"util":12.3,"load":[0.5,0.4,0.3],"temp_c":45,"power_w":null},
		"mem":{"used_mb":65536,"total_mb":131072,"swap_used_mb":0},
		"disks":[{"label":"root","size_mb":476000,"used_mb":120000,"avail_mb":330000,"pct":25}],
		"io":[{"device":"nvme0n1","r_mb_s":12.3,"w_mb_s":45.6}],
		"gpus":[{"label":"gpu0","util":75,"mem_used_mb":24000,"mem_total_mb":24576,"temp_c":60,"power_w":280,"clock_mhz":1600}],
		"procs":[{"label":"router","pid":1234,"cpu":5.2,"rss_mb":1200,"r_mb_s":0,"w_mb_s":0},
			{"label":"model Qwen3.8-27B-Q4_K_M","pid":9999,"cpu":80,"rss_mb":30000,"r_mb_s":1.2,"w_mb_s":0,"gen_tps":23.4}]}`, rid)
	if st := rawPoolReq(t, env.baseURL, env.token, rid, "POST", "/pool/metrics", []byte(valid)); st != 200 {
		t.Fatalf("valid payload: got %d want 200", st)
	}
	if n, _ := env.db.Count(ctx, fmt.Sprintf("select count(*) from router_metrics where router_id = %s", pooldb.UUID(rid))); n != 1 {
		t.Fatalf("router_metrics rows: got %d want 1", n)
	}
	if ok, _ := env.db.FirstBool(ctx, fmt.Sprintf("select cpu_util > 12 and cpu_util < 13 from router_metrics where router_id = %s", pooldb.UUID(rid))); !ok {
		t.Fatalf("cpu_util not ~12.3")
	}
	if ok, _ := env.db.FirstBool(ctx, fmt.Sprintf("select cpu_temp = 45 from router_metrics where router_id = %s", pooldb.UUID(rid))); !ok {
		t.Fatalf("cpu_temp not 45")
	}
	if n, _ := env.db.Count(ctx, fmt.Sprintf("select count(*) from router_metrics_history where router_id = %s", pooldb.UUID(rid))); n < 1 {
		t.Fatalf("history rows: got %d want >= 1", n)
	}
	// the jsonb columns carried the arrays
	if s, _ := env.db.FirstString(ctx, fmt.Sprintf("select disks->0->>'label' from router_metrics where router_id = %s", pooldb.UUID(rid))); s != "root" {
		t.Fatalf("disks[0].label: got %q want root", s)
	}
	if s, _ := env.db.FirstString(ctx, fmt.Sprintf("select procs->1->>'label' from router_metrics where router_id = %s", pooldb.UUID(rid))); s != "model Qwen3.8-27B-Q4_K_M" {
		t.Fatalf("procs[1].label: got %q", s)
	}
	if s, _ := env.db.FirstString(ctx, fmt.Sprintf("select procs->1->>'gen_tps' from router_metrics where router_id = %s", pooldb.UUID(rid))); s != "23.4" {
		t.Fatalf("procs[1].gen_tps: got %q want 23.4", s)
	}

	// 2. a canary extra field is rejected and must NOT appear in the log
	canary := `{"router_id":"` + rid + `","enabled":true,"updated_at":"x",` +
		`"cpu":{"util":1,"load":[0,0,0],"temp_c":null,"power_w":null},` +
		`"mem":{"used_mb":1,"total_mb":1,"swap_used_mb":0},"disks":[],"io":[],"gpus":[],"procs":[],` +
		`"secret_field":"CANARY-LEAK-PROBE"}`
	if st := rawPoolReq(t, env.baseURL, env.token, rid, "POST", "/pool/metrics", []byte(canary)); st != 400 {
		t.Fatalf("canary extra field: got %d want 400", st)
	}
	if strings.Contains(env.logs.String(), "CANARY-LEAK-PROBE") {
		t.Fatalf("canary string leaked into the log")
	}

	// 3. a malformed body is rejected
	if st := rawPoolReq(t, env.baseURL, env.token, rid, "POST", "/pool/metrics", []byte("{not json")); st != 400 {
		t.Fatalf("malformed body: got %d want 400", st)
	}

	// 4. a proc label naming a model this router does NOT advertise is rejected
	badmodel := fmt.Sprintf(`{"router_id":"%s","enabled":true,"updated_at":"x","cpu":{"util":1,"load":[0,0,0],"temp_c":null,"power_w":null},"mem":{"used_mb":1,"total_mb":1,"swap_used_mb":0},"disks":[],"io":[],"gpus":[],"procs":[{"label":"model ghost-model","pid":1,"cpu":0,"rss_mb":0,"r_mb_s":0,"w_mb_s":0}]}`, rid)
	if st := rawPoolReq(t, env.baseURL, env.token, rid, "POST", "/pool/metrics", []byte(badmodel)); st != 400 {
		t.Fatalf("unknown model label: got %d want 400", st)
	}

	// 4b. a negative generation speed is rejected
	badtps := fmt.Sprintf(`{"router_id":"%s","enabled":true,"updated_at":"x","cpu":{"util":1,"load":[0,0,0],"temp_c":null,"power_w":null},"mem":{"used_mb":1,"total_mb":1,"swap_used_mb":0},"disks":[],"io":[],"gpus":[],"procs":[{"label":"router","pid":1,"cpu":0,"rss_mb":0,"r_mb_s":0,"w_mb_s":0,"gen_tps":-1}]}`, rid)
	if st := rawPoolReq(t, env.baseURL, env.token, rid, "POST", "/pool/metrics", []byte(badtps)); st != 400 {
		t.Fatalf("negative gen_tps: got %d want 400", st)
	}

	// 5. the opt-out signal deletes both tables' rows
	disabled := `{"router_id":"` + rid + `","enabled":false}`
	if st := rawPoolReq(t, env.baseURL, env.token, rid, "POST", "/pool/metrics", []byte(disabled)); st != 200 {
		t.Fatalf("opt-out: got %d want 200", st)
	}
	if n, _ := env.db.Count(ctx, fmt.Sprintf("select count(*) from router_metrics where router_id = %s", pooldb.UUID(rid))); n != 0 {
		t.Fatalf("after opt-out router_metrics: got %d want 0", n)
	}
	if n, _ := env.db.Count(ctx, fmt.Sprintf("select count(*) from router_metrics_history where router_id = %s", pooldb.UUID(rid))); n != 0 {
		t.Fatalf("after opt-out history: got %d want 0", n)
	}
}
