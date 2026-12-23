package server

// WS-25 (design B5): the fleet read surface. GET /portal/fleet (cookie session,
// ACTIVE users only) returns live system stats for every member router, visible to
// every authenticated member. It replaces the owner's tmux stats session. Privacy
// (B2): neutral labels, no process names / peers / user data; a peer's machine
// stats are allowed (aggregate CPU/RAM/GPU/disk), the router name is shown (changeable).

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"pool-coordinator/internal/pooldb"
)

type fleetModel struct {
	ModelID   string   `json:"model_id"`
	BusySlots int      `json:"busy_slots"`
	NSlots    int      `json:"n_slots"`
	Status    string   `json:"status"`
	TokS      *float64 `json:"tok_s,omitempty"` // median achieved tokens/s over recent jobs
	// LiveTokS is the current effective total speed: the mean of the last ~10 s of
	// 1 s samples, where each sample is the child's decode tok/s summed across its
	// generating slots (no equal-lane assumption). LiveBusy is the busy-slot count
	// from the most recent sample - the fresh parallelism reading.
	LiveTokS *float64 `json:"live_tok_s,omitempty"`
	LiveBusy *int     `json:"live_busy,omitempty"`
	// Gpu is the Vulkan display name of the physical GPU this model runs on
	// (e.g. "Radeon AI PRO R9700"), so the fleet card shows which card the
	// slots/tok-s belong to. Empty when the router could not resolve it.
	Gpu string `json:"gpu,omitempty"`
}

type fleetMetrics struct {
	UpdatedAt  string          `json:"updated_at"`
	CPUUtil    float64         `json:"cpu_util"`
	CPULoad    []float64       `json:"cpu_load"`
	CPUTemp    *float64        `json:"cpu_temp"`
	MemUsedMB  int64           `json:"mem_used_mb"`
	MemTotalMB int64           `json:"mem_total_mb"`
	SwapUsedMB int64           `json:"swap_used_mb"`
	Disks      json.RawMessage `json:"disks"`
	IO         json.RawMessage `json:"io"`
	GPUs       json.RawMessage `json:"gpus"`
	Procs      json.RawMessage `json:"procs"`
}

type fleetSpark struct {
	CPU   []float64 `json:"cpu"`
	Mem   []int64   `json:"mem"`
	IOIn  []float64 `json:"io_r"`
	IOOut []float64 `json:"io_w"`
}

type fleetRouter struct {
	ID          string        `json:"id"`
	Name        string        `json:"name"`
	MachineName string        `json:"machine_name,omitempty"` // routers sharing this render as one card
	Status      string        `json:"status"`
	LastSeen    string        `json:"last_seen,omitempty"`
	Models      []fleetModel  `json:"models"`
	Metrics     *fleetMetrics `json:"metrics"`
	Sparkline   *fleetSpark   `json:"sparkline"`
}

type fleetClass struct {
	Tag         string `json:"tag"`
	MemberCount int    `json:"members"`
	Workers     int    `json:"workers"`      // sum of parallel slots across all members
	BusyWorkers int    `json:"busy_workers"` // sum of busy slots across all members
	FreeWorkers int    `json:"free_workers"` // workers - busy
	Queued      int    `json:"queued"`
	P50MS       *int64 `json:"p50_ms"`
	P95MS       *int64 `json:"p95_ms"`
}

type fleetResp struct {
	Routers []fleetRouter `json:"routers"`
	Classes []fleetClass  `json:"classes"`
}

// fleetMetricsStaleS: a snapshot older than this is treated as "not reporting".
const fleetMetricsStaleS = 15

func (s *Server) handlePortalFleet(w http.ResponseWriter, r *http.Request) {
	_, ok := s.portalSessionUser(w, r)
	if !ok {
		return
	}
	ctx := r.Context()

	resp := fleetResp{Routers: []fleetRouter{}, Classes: []fleetClass{}}

	// 1. all routers (every member), oldest first
	rrows, err := s.db.Query(ctx, `
select format('%s' || chr(1) || '%s' || chr(1) || '%s', id, coalesce(router_name, ''), coalesce(machine_name, ''))
from routers where deleted_at is null order by created_at`)
	if err != nil {
		http.Error(w, "fleet: routers", http.StatusInternalServerError)
		return
	}
	routerIDs := []string{}
	nameByID := map[string]string{}
	machineByID := map[string]string{}
	for _, row := range rrows {
		parts := strings.Split(row, "\x01")
		if len(parts) < 2 {
			continue // skip a malformed row rather than fail the response (design CL2 L10)
		}
		routerIDs = append(routerIDs, parts[0])
		nameByID[parts[0]] = parts[1]
		if len(parts) >= 3 {
			machineByID[parts[0]] = parts[2]
		}
	}

	// effective tokens/s per (router, model): median achieved throughput over the
	// member's last 16 successful jobs - the same window dispatch's measuredSpeeds
	// ranks by - so the dashboard shows the speed the scheduler actually sees.
	tokSByRM := map[string]float64{}
	if trows, terr := s.db.Query(ctx, `
select router_id::text || chr(1) || model_id::text || chr(1) ||
       coalesce(percentile_cont(0.5) within group (order by (response_tokens::float8 / t_service_ms) * 1000)::text, '')
from (
  select router_id, model_id, response_tokens, t_service_ms,
         row_number() over (partition by router_id, model_id order by created_at desc) as rn
  from records
  where ok and response_tokens >= 16 and t_service_ms > 0
) t where rn <= 16
group by router_id, model_id`); terr == nil {
		for _, row := range trows {
			p := strings.Split(row, "\x01")
			if len(p) < 3 || p[2] == "" {
				continue
			}
			if v, err := strconv.ParseFloat(strings.TrimSpace(p[2]), 64); err == nil {
				tokSByRM[p[0]+"\x01"+p[1]] = v
			}
		}
	}

	// current effective speed + parallelism per (router, model): the mean of the
	// last ~10 s of 1 s live-speed samples, plus the most recent busy-slot count.
	// This is the "right now" view; TokS above is the historical per-job median.
	liveTokSByRM := map[string]float64{}
	liveBusyByRM := map[string]int{}
	if srows, serr := s.db.Query(ctx, `
select router_id::text || chr(1) || model_id::text || chr(1) ||
       round(avg(gen_tps)::numeric, 1)::text || chr(1) ||
       coalesce((array_agg(n_busy_slots order by ts desc))[1]::text, '')
from router_speed_samples
where ts > now() - interval '10 seconds'
group by router_id, model_id`); serr == nil {
		for _, row := range srows {
			p := strings.Split(row, "\x01")
			if len(p) < 4 {
				continue
			}
			key := p[0] + "\x01" + p[1]
			if v, err := strconv.ParseFloat(strings.TrimSpace(p[2]), 64); err == nil {
				liveTokSByRM[key] = v
			}
			if b, err := strconv.Atoi(strings.TrimSpace(p[3])); err == nil {
				liveBusyByRM[key] = b
			}
		}
	}

	// 2. models per router (advertised + sleeping), busy/n_slots for the slot bars
	modelsByRouter := map[string][]fleetModel{}
	if len(routerIDs) > 0 {
		// one query; the model_id / status have no commas in practice, but use chr(1) to be safe
		mrows, err := s.db.Query(ctx, fmt.Sprintf(`
select format('%%s' || chr(1) || '%%s' || chr(1) || '%%s' || chr(1) || '%%s' || chr(1) || '%%s' || chr(1) || '%%s',
               rm.router_id, rm.model_id, rm.busy_slots, rm.n_slots, rm.status, coalesce(rm.gpu, ''))
from router_models rm
join routers rt on rt.id = rm.router_id
where rt.deleted_at is null and rm.status in ('loaded','excluded')
order by rm.model_id, rm.router_id`))
		if err == nil {
			for _, row := range mrows {
				parts := strings.Split(row, "\x01")
				if len(parts) < 6 {
					continue
				}
				m := fleetModel{ModelID: parts[1], Status: parts[4], Gpu: parts[5]}
				m.BusySlots, _ = strconv.Atoi(parts[2])
				m.NSlots, _ = strconv.Atoi(parts[3])
				if v, ok := tokSByRM[parts[0]+"\x01"+parts[1]]; ok {
					m.TokS = &v
				}
				if v, ok := liveTokSByRM[parts[0]+"\x01"+parts[1]]; ok {
					m.LiveTokS = &v
				}
				if b, ok := liveBusyByRM[parts[0]+"\x01"+parts[1]]; ok {
					m.LiveBusy = &b
				}
				modelsByRouter[parts[0]] = append(modelsByRouter[parts[0]], m)
			}
		}
	}

	// 3. latest metrics per router (one row each) + the history for the sparkline
	type metricsRow struct {
		updatedStr string
		m          fleetMetrics
		stale      bool
	}
	metricsByRouter := map[string]metricsRow{}
	if len(routerIDs) > 0 {
		// the jsonb arrays carry commas, so read them as separate chr(1)-joined fields
		mrows, err := s.db.Query(ctx, `
select format('%s' || chr(1) || '%s' || chr(1) || '%s' || chr(1) || '%s' || chr(1) || '%s' || chr(1) ||
               '%s' || chr(1) || '%s' || chr(1) || '%s' || chr(1) || '%s' || chr(1) || '%s' || chr(1) ||
               '%s' || chr(1) || '%s' || chr(1) || '%s' || chr(1) || '%s' || chr(1) || '%s',
               router_id, updated_at::text, coalesce(cpu_util::text,'0'), coalesce(cpu_load1::text,'0'),
               coalesce(cpu_load5::text,'0'), coalesce(cpu_load15::text,'0'), coalesce(cpu_temp::text,''),
               coalesce(mem_used_mb::text,'0'), coalesce(mem_total_mb::text,'0'), coalesce(swap_used_mb::text,'0'),
               coalesce(disks::text,'[]'), coalesce(io::text,'[]'), coalesce(gpus::text,'[]'), coalesce(procs::text,'[]'),
               case when updated_at < now() - interval '15 seconds' then '1' else '0' end)
from router_metrics`)
		if err == nil {
			for _, row := range mrows {
				p := strings.Split(row, "\x01")
				if len(p) < 15 {
					continue
				}
				m := fleetMetrics{UpdatedAt: p[1], Disks: json.RawMessage(p[10]), IO: json.RawMessage(p[11]),
					GPUs: json.RawMessage(p[12]), Procs: json.RawMessage(p[13])}
				m.CPUUtil, _ = strconv.ParseFloat(p[2], 64)
				l1, _ := strconv.ParseFloat(p[3], 64)
				l5, _ := strconv.ParseFloat(p[4], 64)
				l15, _ := strconv.ParseFloat(p[5], 64)
				m.CPULoad = []float64{l1, l5, l15}
				if p[6] != "" {
					if v, err := strconv.ParseFloat(p[6], 64); err == nil {
						m.CPUTemp = &v
					}
				}
				m.MemUsedMB, _ = strconv.ParseInt(p[7], 10, 64)
				m.MemTotalMB, _ = strconv.ParseInt(p[8], 10, 64)
				m.SwapUsedMB, _ = strconv.ParseInt(p[9], 10, 64)
				// p[14] is the staleness flag computed in SQL ('1' = older than 15 s)
				stale := p[14] == "1"
				metricsByRouter[p[0]] = metricsRow{updatedStr: p[1], m: m, stale: stale}
			}
		}
	}

	// 4. sparkline: the most recent 120 history samples per router (cpu/mem/io)
	type sparkAcc struct {
		cpu, mem, ioR, ioW []float64
	}
	sparkByRouter := map[string]*sparkAcc{}
	if len(routerIDs) > 0 {
		// newest first; keep the first 120 per router, then reverse for a left-to-right sparkline
		srows, err := s.db.Query(ctx, `
select router_id::text, coalesce(cpu_util::text,'0'), coalesce(mem_used_mb::text,'0'),
       coalesce(io_r::text,'0'), coalesce(io_w::text,'0')
from router_metrics_history order by ts desc limit 512`)
		if err == nil {
			counts := map[string]int{}
			for _, row := range srows {
				p := strings.Split(row, ",") // numeric fields: no commas, safe to split
				if len(p) < 5 {
					continue
				}
				rid := p[0]
				if counts[rid] >= 120 {
					continue
				}
				counts[rid]++
				acc := sparkByRouter[rid]
				if acc == nil {
					acc = &sparkAcc{}
					sparkByRouter[rid] = acc
				}
				cpu, _ := strconv.ParseFloat(p[1], 64)
				mem, _ := strconv.ParseInt(p[2], 10, 64)
				ioR, _ := strconv.ParseFloat(p[3], 64)
				ioW, _ := strconv.ParseFloat(p[4], 64)
				acc.cpu = append(acc.cpu, cpu)
				acc.mem = append(acc.mem, float64(mem))
				acc.ioR = append(acc.ioR, ioR)
				acc.ioW = append(acc.ioW, ioW)
			}
		}
	}

	// 5. assemble the router cards (newest history first -> reverse for a left-to-right line)
	for _, rid := range routerIDs {
		rt := fleetRouter{ID: rid, Name: nameByID[rid], MachineName: machineByID[rid], Models: modelsByRouter[rid]}
		if rt.Models == nil {
			rt.Models = []fleetModel{}
		}
		if s.Connected(rid) {
			rt.Status = "online"
		} else {
			rt.Status = "offline"
		}
		if lr, ok := metricsByRouter[rid]; ok && !lr.stale {
			m := lr.m
			rt.Metrics = &m
		}
		if acc, ok := sparkByRouter[rid]; ok {
			sp := fleetSpark{}
			for i := len(acc.cpu) - 1; i >= 0; i-- {
				sp.CPU = append(sp.CPU, acc.cpu[i])
			}
			for i := len(acc.mem) - 1; i >= 0; i-- {
				sp.Mem = append(sp.Mem, int64(acc.mem[i]))
			}
			for i := len(acc.ioR) - 1; i >= 0; i-- {
				sp.IOIn = append(sp.IOIn, acc.ioR[i])
			}
			for i := len(acc.ioW) - 1; i >= 0; i-- {
				sp.IOOut = append(sp.IOOut, acc.ioW[i])
			}
			if len(sp.CPU) > 0 {
				rt.Sparkline = &sp
			}
		}
		resp.Routers = append(resp.Routers, rt)
	}

	// 6. the class table (reuse the dispatch classAds) + service-time p50/p95 over 1 h
	ads, err := s.classAds(ctx)
	if err == nil {
		for _, a := range ads {
			workers, busy := 0, 0
			for _, m := range a.Members {
				workers += m.NSlots
				busy += m.BusySlots
			}
			c := fleetClass{Tag: a.Tag, MemberCount: a.MemberCount,
				Workers: workers, BusyWorkers: busy, FreeWorkers: workers - busy, Queued: a.Queued}
			if p50, p95, ok := s.classServicePercents(ctx, a.Tag); ok {
				c.P50MS = &p50
				c.P95MS = &p95
			}
			resp.Classes = append(resp.Classes, c)
		}
	}

	writeJSON(w, http.StatusOK, resp)
}

// classServicePercents returns (p50, p95) of t_service_ms over the last hour for a class.
func (s *Server) classServicePercents(ctx context.Context, tag string) (int64, int64, bool) {
	rows, err := s.db.Query(ctx, fmt.Sprintf(`
select coalesce(percentile_cont(0.5) within group (order by t_service_ms)::text, ''),
       coalesce(percentile_cont(0.95) within group (order by t_service_ms)::text, '')
from records
where class_id = %s and t_service_ms is not null and created_at > now() - interval '1 hour'`,
		pooldb.S(tag)))
	if err != nil || len(rows) == 0 {
		return 0, 0, false
	}
	p := strings.Split(rows[0], ",")
	if len(p) < 2 || p[0] == "" || p[1] == "" {
		return 0, 0, false
	}
	p50, e1 := strconv.ParseInt(strings.Trim(strings.Split(p[0], ".")[0], " "), 10, 64)
	p95, e2 := strconv.ParseInt(strings.Trim(strings.Split(p[1], ".")[0], " "), 10, 64)
	if e1 != nil || e2 != nil {
		return 0, 0, false
	}
	return p50, p95, true
}
