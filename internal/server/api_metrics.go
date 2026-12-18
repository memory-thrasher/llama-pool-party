package server

// WS-24 (design B4): the coordinator ingests the member router's system-metrics
// snapshot (POST /pool/metrics) and stores latest + a short history. Privacy (B2):
// neutral labels only. Hardening (CL2 M7): bounded body, typed decode with
// DisallowUnknownFields, every string allowlisted, and NO decode/DB error string
// is ever logged or returned (fixed message + router id + byte count).

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"pool-coordinator/internal/pooldb"
)

const metricsMaxBytes = 16 * 1024 // the payload is < 4 KB

// poolMetrics mirrors the fork's compact payload (pool-metrics.h build_metrics_payload).
type poolMetricsProc struct {
	Label string  `json:"label"`
	PID   int64   `json:"pid"`
	CPU   float64 `json:"cpu"`
	RSSMB int64   `json:"rss_mb"`
	RMBs  float64 `json:"r_mb_s"`
	WMBs  float64 `json:"w_mb_s"`
	// GenTPS is the live generation speed (tokens/s) of a model child that is
	// generating right now; nil when the child is idle or the field is absent
	GenTPS *float64 `json:"gen_tps"`
}

type poolMetricsDisk struct {
	Label   string  `json:"label"`
	SizeMB  int64   `json:"size_mb"`
	UsedMB  int64   `json:"used_mb"`
	AvailMB int64   `json:"avail_mb"`
	Pct     float64 `json:"pct"`
}

type poolMetricsIO struct {
	Device string  `json:"device"`
	RMBs   float64 `json:"r_mb_s"`
	WMBs   float64 `json:"w_mb_s"`
}

type poolMetricsGPU struct {
	Label      string   `json:"label"`
	Util       float64  `json:"util"`
	MemUsedMB  int64    `json:"mem_used_mb"`
	MemTotalMB int64    `json:"mem_total_mb"`
	TempC      *float64 `json:"temp_c"`
	PowerW     *float64 `json:"power_w"`
	ClockMHz   float64  `json:"clock_mhz"`
}

type poolMetricsCPU struct {
	Util   float64   `json:"util"`
	Load   []float64 `json:"load"`
	TempC  *float64  `json:"temp_c"`
	PowerW *float64  `json:"power_w"`
}

type poolMetricsMem struct {
	UsedMB     int64 `json:"used_mb"`
	TotalMB    int64 `json:"total_mb"`
	SwapUsedMB int64 `json:"swap_used_mb"`
}

type poolMetrics struct {
	RouterID  string            `json:"router_id"`
	Enabled   bool              `json:"enabled"`
	UpdatedAt string            `json:"updated_at"`
	CPU       poolMetricsCPU    `json:"cpu"`
	Mem       poolMetricsMem    `json:"mem"`
	Disks     []poolMetricsDisk `json:"disks"`
	IO        []poolMetricsIO   `json:"io"`
	GPUs      []poolMetricsGPU  `json:"gpus"`
	Procs     []poolMetricsProc `json:"procs"`
}

var (
	metricsLabelRouter = regexp.MustCompile(`^router$`)
	metricsLabelModel  = regexp.MustCompile(`^model [a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)
	metricsDiskLabel   = regexp.MustCompile(`^(root|disk[0-9]+)$`)
	metricsDevice      = regexp.MustCompile(`^(nvme[0-9]+n[0-9]+|sd[a-z]+|dm-[0-9]+)$`)
	metricsGPU         = regexp.MustCompile(`^gpu[0-9]+$`)
)

// validatePoolMetrics allowlists every string and bounds the arrays. A failure is
// a reject; the caller uses a fixed message (no detail).
func (s *Server) validatePoolMetrics(ctx context.Context, routerID string, m *poolMetrics) bool {
	if pooldb.UUID(m.RouterID) == "NULL" {
		return false
	}
	// the opt-out signal is a minimal {router_id, enabled:false}; nothing else to allowlist
	if !m.Enabled {
		return true
	}
	if len(m.Disks) > 16 || len(m.IO) > 16 || len(m.GPUs) > 8 || len(m.Procs) > 32 {
		return false
	}
	if len(m.CPU.Load) != 3 {
		return false
	}
	for _, d := range m.Disks {
		if !metricsDiskLabel.MatchString(d.Label) {
			return false
		}
	}
	for _, o := range m.IO {
		if !metricsDevice.MatchString(o.Device) {
			return false
		}
	}
	for _, g := range m.GPUs {
		if !metricsGPU.MatchString(g.Label) {
			return false
		}
	}
	// the "model <name>" label must name one of this router's advertised models
	models, _ := s.db.Query(ctx, fmt.Sprintf("select model_id from router_models where router_id = %s", pooldb.UUID(routerID)))
	known := map[string]bool{}
	for _, n := range models {
		known[n] = true
	}
	for _, p := range m.Procs {
		if p.GenTPS != nil && *p.GenTPS < 0 {
			return false // a negative generation speed is not a real measurement
		}
		if metricsLabelRouter.MatchString(p.Label) {
			continue
		}
		if !metricsLabelModel.MatchString(p.Label) {
			return false
		}
		if !known[strings.TrimPrefix(p.Label, "model ")] {
			return false
		}
	}
	return true
}

func sqlReal(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

func (s *Server) handlePoolMetrics(w http.ResponseWriter, r *http.Request) {
	userID, err := s.authUser(r)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	routerID, err := s.routerFromHeader(r)
	if err != nil {
		http.Error(w, "bad router id", http.StatusBadRequest)
		return
	}
	if !s.routerMustOwn(w, r, userID, routerID) {
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, metricsMaxBytes)
	n, err := io.ReadAll(r.Body)
	if err != nil {
		// the reader hit the cap (http.ErrBodyTooLarge) or the transport was malformed
		s.logf("metrics: bad body router=%s bytes=%d (dropped, no detail)", short(routerID), len(n))
		http.Error(w, "metrics body too large", http.StatusBadRequest)
		return
	}

	var m poolMetrics
	dec := json.NewDecoder(bytes.NewReader(n))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		s.logf("metrics: bad payload router=%s bytes=%d (dropped, no detail)", short(routerID), len(n))
		http.Error(w, "bad metrics payload", http.StatusBadRequest)
		return
	}
	if !s.validatePoolMetrics(r.Context(), routerID, &m) {
		s.logf("metrics: invalid payload router=%s bytes=%d (dropped, no detail)", short(routerID), len(n))
		http.Error(w, "invalid metrics payload", http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	if !m.Enabled {
		// opt-out signal (design B2): delete this router's rows; the fork retries until acked
		if err := s.deleteRouterMetrics(ctx, routerID); err != nil {
			s.logf("metrics: delete failed router=%s (no detail)", short(routerID))
			http.Error(w, "metrics delete failed", http.StatusInternalServerError)
			return
		}
	} else if err := s.upsertRouterMetrics(ctx, routerID, m); err != nil {
		s.logf("metrics: store failed router=%s bytes=%d (no detail)", short(routerID), len(n))
		http.Error(w, "metrics store failed", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	fmt.Fprint(w, `{"ok":true}`)
}

// upsertRouterMetrics stores the latest snapshot + appends the history row, and
// prunes this router's expired history in the same write (design B4, CL2 L9).
func (s *Server) upsertRouterMetrics(ctx context.Context, routerID string, m poolMetrics) error {
	disks, _ := json.Marshal(m.Disks)
	ioArr, _ := json.Marshal(m.IO)
	gpus, _ := json.Marshal(m.GPUs)
	procs, _ := json.Marshal(m.Procs)

	ioR, ioW := 0.0, 0.0
	for _, o := range m.IO {
		ioR += o.RMBs
		ioW += o.WMBs
	}

	tempC := "NULL"
	if m.CPU.TempC != nil {
		tempC = strconv.FormatInt(int64(*m.CPU.TempC), 10)
	}
	powerW := "NULL"
	if m.CPU.PowerW != nil {
		powerW = sqlReal(*m.CPU.PowerW)
	}
	l1, l5, l15 := 0.0, 0.0, 0.0
	if len(m.CPU.Load) == 3 {
		l1, l5, l15 = m.CPU.Load[0], m.CPU.Load[1], m.CPU.Load[2]
	}

	upsert := fmt.Sprintf(`
insert into router_metrics
    (router_id, updated_at, cpu_util, cpu_load1, cpu_load5, cpu_load15, cpu_temp, cpu_power,
     mem_used_mb, mem_total_mb, swap_used_mb, disks, io, gpus, procs)
values
    (%s, now(), %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s::jsonb, %s::jsonb)
on conflict (router_id) do update set
    updated_at = excluded.updated_at,
    cpu_util = excluded.cpu_util,
    cpu_load1 = excluded.cpu_load1, cpu_load5 = excluded.cpu_load5, cpu_load15 = excluded.cpu_load15,
    cpu_temp = excluded.cpu_temp, cpu_power = excluded.cpu_power,
    mem_used_mb = excluded.mem_used_mb, mem_total_mb = excluded.mem_total_mb, swap_used_mb = excluded.swap_used_mb,
    disks = excluded.disks, io = excluded.io, gpus = excluded.gpus, procs = excluded.procs`,
		pooldb.UUID(routerID),
		sqlReal(m.CPU.Util), sqlReal(l1), sqlReal(l5), sqlReal(l15), tempC, powerW,
		pooldb.I64(m.Mem.UsedMB), pooldb.I64(m.Mem.TotalMB), pooldb.I64(m.Mem.SwapUsedMB),
		pooldb.S(string(disks)), pooldb.S(string(ioArr)), pooldb.S(string(gpus)), pooldb.S(string(procs)))
	if err := s.db.Exec(ctx, upsert); err != nil {
		return err
	}

	hist := fmt.Sprintf(`
insert into router_metrics_history (router_id, ts, cpu_util, mem_used_mb, io_r, io_w)
values (%s, now(), %s, %s, %s, %s)`,
		pooldb.UUID(routerID), sqlReal(m.CPU.Util), pooldb.I64(m.Mem.UsedMB), sqlReal(ioR), sqlReal(ioW))
	if err := s.db.Exec(ctx, hist); err != nil {
		return err
	}

	_ = s.db.Exec(ctx, fmt.Sprintf(
		"delete from router_metrics_history where router_id = %s and ts < now() - interval '15 minutes'",
		pooldb.UUID(routerID)))
	return nil
}

func (s *Server) deleteRouterMetrics(ctx context.Context, routerID string) error {
	if err := s.db.Exec(ctx, fmt.Sprintf("delete from router_metrics where router_id = %s", pooldb.UUID(routerID))); err != nil {
		return err
	}
	return s.db.Exec(ctx, fmt.Sprintf("delete from router_metrics_history where router_id = %s", pooldb.UUID(routerID)))
}

// poolSpeedSample mirrors the fork's 1 s live-speed sample (pool-metrics.cpp
// post_speed_sample): one generating model's effective tok/s + busy-slot count.
type poolSpeedSample struct {
	RouterID   string  `json:"router_id"`
	ModelID    string  `json:"model_id"`
	GenTPS     float64 `json:"gen_tps"`
	NBusySlots int     `json:"n_busy_slots"`
}

const speedSampleMaxBytes = 512 // {router_id, model_id, gen_tps, n_busy_slots} fits well under this

// handlePoolMetricsSpeed ingests one 1 s live-speed sample. Same auth + privacy
// discipline as handlePoolMetrics: bounded body, typed decode with
// DisallowUnknownFields, allowlisted model_id, no decode/DB error detail logged.
func (s *Server) handlePoolMetricsSpeed(w http.ResponseWriter, r *http.Request) {
	userID, err := s.authUser(r)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	routerID, err := s.routerFromHeader(r)
	if err != nil {
		http.Error(w, "bad router id", http.StatusBadRequest)
		return
	}
	if !s.routerMustOwn(w, r, userID, routerID) {
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, speedSampleMaxBytes)
	n, err := io.ReadAll(r.Body)
	if err != nil {
		s.logf("speed: bad body router=%s bytes=%d (dropped, no detail)", short(routerID), len(n))
		http.Error(w, "speed sample body too large", http.StatusBadRequest)
		return
	}

	var m poolSpeedSample
	dec := json.NewDecoder(bytes.NewReader(n))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		s.logf("speed: bad payload router=%s bytes=%d (dropped, no detail)", short(routerID), len(n))
		http.Error(w, "bad speed payload", http.StatusBadRequest)
		return
	}
	if pooldb.UUID(m.RouterID) == "NULL" || len(m.ModelID) == 0 || len(m.ModelID) > 64 ||
		m.GenTPS < 0 || m.GenTPS > 100000 || m.NBusySlots < 0 || m.NBusySlots > 256 {
		s.logf("speed: invalid payload router=%s (dropped, no detail)", short(routerID))
		http.Error(w, "invalid speed payload", http.StatusBadRequest)
		return
	}
	// model_id must name one of this router's advertised models (allowlist, as for metrics labels)
	models, _ := s.db.Query(r.Context(), fmt.Sprintf("select model_id from router_models where router_id = %s", pooldb.UUID(routerID)))
	known := false
	for _, name := range models {
		if name == m.ModelID {
			known = true
			break
		}
	}
	if !known {
		s.logf("speed: unknown model router=%s (dropped, no detail)", short(routerID))
		http.Error(w, "invalid speed payload", http.StatusBadRequest)
		return
	}

	if err := s.storeSpeedSample(r.Context(), routerID, m); err != nil {
		s.logf("speed: store failed router=%s (no detail)", short(routerID))
		http.Error(w, "speed store failed", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	fmt.Fprint(w, `{"ok":true}`)
}

// storeSpeedSample inserts one 1 s sample and prunes this router's samples older
// than ~24 h in the same write (the durable summarized histogram lives on the router).
func (s *Server) storeSpeedSample(ctx context.Context, routerID string, m poolSpeedSample) error {
	if err := s.db.Exec(ctx, fmt.Sprintf(
		"insert into router_speed_samples (router_id, model_id, ts, gen_tps, n_busy_slots) values (%s, %s, now(), %s, %d)",
		pooldb.UUID(routerID), pooldb.S(m.ModelID), sqlReal(m.GenTPS), m.NBusySlots)); err != nil {
		return err
	}
	return s.db.Exec(ctx, fmt.Sprintf(
		"delete from router_speed_samples where router_id = %s and ts < now() - interval '24 hours'",
		pooldb.UUID(routerID)))
}
