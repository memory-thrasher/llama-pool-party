package server

// WS-25 (design B5): the fleet read surface. GET /portal/fleet (cookie session,
// ACTIVE only) returns every member router with its models, latest metrics snapshot
// (null when stale), sparkline, and the class table. No cookie -> 401.

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"pool-coordinator/internal/pooldb"
	"pool-coordinator/protocol/go/poolproto"
)

func TestWS25_PortalFleet(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()

	// a router that advertises pool-text-md and reports metrics
	fr := NewFakeRouter(env.baseURL, env.token, "fr-fleet", "fake-fleet")
	fr.LoadModel("Qwen3.8-27B-Q4_K_M", []string{"pool-text-md"}, 262144, 3, 0, poolproto.ModelLoaded)
	must(t, fr.Connect(ctx))
	defer fr.Disconnect()
	rid := fr.ID()

	payload := fmt.Sprintf(`{"router_id":"%s","enabled":true,"updated_at":"2026-12-04T22:00:00Z",
		"cpu":{"util":42.5,"load":[1.1,0.9,0.7],"temp_c":55,"power_w":null},
		"mem":{"used_mb":81920,"total_mb":131072,"swap_used_mb":0},
		"disks":[{"label":"root","size_mb":476000,"used_mb":200000,"avail_mb":276000,"pct":42}],
		"io":[{"device":"nvme0n1","r_mb_s":3.3,"w_mb_s":8.8}],
		"gpus":[{"label":"gpu0","util":90,"mem_used_mb":24000,"mem_total_mb":24576,"temp_c":62,"power_w":300,"clock_mhz":1700}],
		"procs":[{"label":"router","pid":1,"cpu":2.0,"rss_mb":800,"r_mb_s":0,"w_mb_s":0},
			{"label":"model Qwen3.8-27B-Q4_K_M","pid":2,"cpu":70,"rss_mb":29000,"r_mb_s":0.5,"w_mb_s":0}]}`, rid)
	if st := rawPoolReq(t, env.baseURL, env.token, rid, "POST", "/pool/metrics", []byte(payload)); st != 200 {
		t.Fatalf("metrics post: got %d want 200", st)
	}

	// log in (active admin) and fetch the fleet
	_, cookie := portalLogin(t, env.baseURL, env.token)
	resp, raw := portalDo(t, "GET", env.baseURL+"/portal/fleet", cookie, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("/portal/fleet: got %d want 200: %s", resp.StatusCode, raw[:min(300, len(raw))])
	}
	var fleet struct {
		Routers []struct {
			ID      string `json:"id"`
			Name    string `json:"name"`
			Status  string `json:"status"`
			Models  []struct {
				ModelID   string `json:"model_id"`
				BusySlots int    `json:"busy_slots"`
				NSlots    int    `json:"n_slots"`
			} `json:"models"`
			Metrics *struct {
				CPUUtil   float64 `json:"cpu_util"`
				GPUs      json.RawMessage `json:"gpus"`
			} `json:"metrics"`
			Sparkline *struct {
				CPU []float64 `json:"cpu"`
			} `json:"sparkline"`
		} `json:"routers"`
		Classes []struct {
			Tag         string `json:"tag"`
			MemberCnt   int    `json:"members"`
			Workers     int    `json:"workers"`
			BusyWorkers int    `json:"busy_workers"`
			FreeWorkers int    `json:"free_workers"`
		} `json:"classes"`
	}
	if err := json.Unmarshal([]byte(raw), &fleet); err != nil {
		t.Fatalf("bad fleet json: %v", err)
	}
	if len(fleet.Routers) != 1 {
		t.Fatalf("routers: got %d want 1", len(fleet.Routers))
	}
	rt := fleet.Routers[0]
	if rt.ID != rid {
		t.Fatalf("router id: got %s want %s", rt.ID, rid)
	}
	if rt.Status != "online" {
		t.Fatalf("router status: got %s want online", rt.Status)
	}
	if len(rt.Models) != 1 || rt.Models[0].ModelID != "Qwen3.8-27B-Q4_K_M" || rt.Models[0].NSlots != 3 {
		t.Fatalf("models: %+v", rt.Models)
	}
	if rt.Metrics == nil {
		t.Fatalf("metrics is nil (should be fresh)")
	}
	if rt.Metrics.CPUUtil < 42.0 || rt.Metrics.CPUUtil > 43.0 {
		t.Fatalf("metrics cpu_util: got %f", rt.Metrics.CPUUtil)
	}
	if rt.Sparkline == nil || len(rt.Sparkline.CPU) < 1 {
		t.Fatalf("sparkline missing cpu samples")
	}
	// the class table carries pool-text-md with 1 member and its 3 worker slots
	found := false
	for _, c := range fleet.Classes {
		if c.Tag == "pool-text-md" {
			found = true
			if c.MemberCnt != 1 {
				t.Fatalf("pool-text-md members: got %d want 1", c.MemberCnt)
			}
			if c.Workers != 3 || c.BusyWorkers != 0 || c.FreeWorkers != 3 {
				t.Fatalf("pool-text-md workers: got %d busy %d free %d, want 3/0/3",
					c.Workers, c.BusyWorkers, c.FreeWorkers)
			}
		}
	}
	if !found {
		t.Fatalf("pool-text-md not in the class table: %+v", fleet.Classes)
	}

	// no cookie -> 401
	respNo, _ := portalDo(t, "GET", env.baseURL+"/portal/fleet", "", nil)
	if respNo.StatusCode != 401 {
		t.Fatalf("no cookie: got %d want 401", respNo.StatusCode)
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

var _ = pooldb.S // keep the import
