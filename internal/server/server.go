// Package server implements the coordinator's HTTP plane (WS-06): the
// protocol endpoints (POST /pool/events, GET /pool/subscribe with SSE and
// long-poll modes, job intake, body pull, the D-D6 live response relay
// GET/PUT .../response, and GET /pool/classes) and GET /healthz. It is
// stdlib-only and is backed by the dispatch engine (internal/dispatch) and
// postgres (internal/pooldb).
package server

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"pool-coordinator/internal/config"
	"pool-coordinator/internal/dispatch"
	"pool-coordinator/internal/pooldb"
)

// Server is the HTTP plane. It owns the subscribe sessions, the response-relay
// pipes, and the dispatch engine. Start it with Run.
type Server struct {
	cfg  config.Config
	db   *pooldb.DB
	disp *dispatch.Dispatcher
	logs io.Writer

	dataDir string

	// mu guards subs.
	mu   sync.Mutex
	subs map[string]*session

	// pipesMu guards pipes.
	pipesMu sync.Mutex
	pipes   map[string]*relayPipe

	// waitersMu guards waiters: the terminal slots of the held harness
	// sockets of direct-intake (coordinator-origin) jobs, by job id.
	waitersMu sync.Mutex
	waiters   map[string]chan directTerminal

	// keepalive is the queued-stream keepalive interval of a held harness
	// socket (<= 15s, under pi's 30s idle timeout).
	keepalive time.Duration

	// confirmInsert is the post-insert confirm of a direct-intake job
	// (confirmDirectInsert); a field so a test can fail it after the insert
	// committed.
	confirmInsert func(ctx context.Context, jobID string) (int, error)
}

// New returns a Server. dataDir is where request bodies are staged while
// queued (POOL_DATA_DIR, default ./data). logs receives the startup banner
// and one-line operational messages (ids, tags, counts, timings - never body
// content, D-I1).
func New(cfg config.Config, db *pooldb.DB, dataDir string, logs io.Writer) *Server {
	if cfg.HeartbeatMS <= 0 {
		cfg.HeartbeatMS = config.DefaultHeartbeatMS
	}
	if cfg.DedupeWindowMS <= 0 {
		cfg.DedupeWindowMS = config.DefaultDedupeWindowMS
	}
	s := &Server{
		cfg: cfg, db: db, logs: logs,
		dataDir: dataDir,
		subs:    make(map[string]*session),
		pipes:   make(map[string]*relayPipe),
		waiters: make(map[string]chan directTerminal),

		keepalive: 15 * time.Second,
	}
	s.confirmInsert = s.confirmDirectInsert
	// e2e fix: a job becomes offerable only once the origin has staged its body
	// (catalog: "queued when the body PUT completes"). Without this the 1s sweep
	// can offer the job before the body PUT lands, and the PUT then 409s.
	bodyReady := func(jobID string) bool {
		_, err := os.Stat(filepath.Join(dataDir, "jobs", jobID))
		return err == nil
	}
	opts := dispatch.Opts{MaxBounces: cfg.MaxBounces, LeaseDefaultMS: cfg.OfferLeaseMS,
		ContIdleMS: cfg.ContIdleMS, ContPreferMS: cfg.ContPreferMS,
		JobExpiryMS: cfg.JobExpiryMS, RunningCapMS: cfg.RunningCapMS, BodyReady: bodyReady,
		FairWindowMS: cfg.FairWindowMS, FairTopK: cfg.FairTopK, ParkBackoffMS: cfg.ParkBackoffMS,
		MemberlessGraceMS: cfg.MemberlessGraceMS,
		BatchWeight:       cfg.BatchWeight, BatchExpiryMS: cfg.BatchExpiryMS,
		Housekeep: s.sweepPortalSessions}
	s.disp = dispatch.New(db, s, opts, s.purgeBody)
	return s
}

// Dispatcher exposes the dispatch engine (used by tests).
func (s *Server) Dispatcher() *dispatch.Dispatcher { return s.disp }

// Handler returns the HTTP handler (all routes).
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /pool/events", s.handleEvents)
	mux.HandleFunc("GET /pool/subscribe", s.handleSubscribe)
	mux.HandleFunc("POST /pool/jobs", s.handleIntake)
	mux.HandleFunc("PUT /pool/jobs/{id}/body", s.handlePutBody)
	mux.HandleFunc("GET /pool/jobs/{id}/body", s.handleGetBody)
	mux.HandleFunc("GET /pool/jobs/{id}/response", s.handleGetResponse)
	mux.HandleFunc("PUT /pool/jobs/{id}/response", s.handlePutResponse)
	mux.HandleFunc("GET /pool/classes", s.handleClasses)
	mux.HandleFunc("POST /pool/metrics", s.handlePoolMetrics)
	mux.HandleFunc("POST /pool/metrics/speed", s.handlePoolMetricsSpeed)
	mux.HandleFunc("GET /healthz", s.handleHealthz)

	// Direct intake (WS-20/21): the OpenAI-compatible surface at the root, for
	// a GPU-less harness (Bearer B) and the browser (Basic B). The router
	// serves the listing on both paths (server.cpp:182-183).
	mux.HandleFunc("GET /models", s.handleModels)
	mux.HandleFunc("GET /v1/models", s.handleModels)
	mux.HandleFunc("GET /props", s.handleProps)
	mux.HandleFunc("POST /v1/chat/completions", s.handleChatCompletions)

	// Admin endpoints
	mux.HandleFunc("POST /api/admin/users/invite", s.handleAdminInviteUser)
	mux.HandleFunc("GET /api/admin/users", s.handleAdminListUsers)
	mux.HandleFunc("GET /api/admin/metrics", s.handleAdminMetrics)
	mux.HandleFunc("POST /api/admin/users/{id}/suspend", s.handleAdminSuspendUser)
	mux.HandleFunc("POST /api/admin/users/{id}/activate", s.handleAdminActivateUser)
	mux.HandleFunc("POST /api/admin/tokens/revoke", s.handleAdminRevokeToken)

	// Self-service endpoints
	mux.HandleFunc("POST /api/auth/activate", s.handleSelfActivate)
	mux.HandleFunc("GET /api/me", s.handleMe)
	mux.HandleFunc("POST /api/me/tokens", s.handleMeCreateToken)
	mux.HandleFunc("POST /api/me/tokens/revoke", s.handleMeRevokeToken)

	// Portal (WS-14): cookie sessions, member self-service, admin mirror
	mux.HandleFunc("POST /portal/login", s.handlePortalLogin)
	mux.HandleFunc("POST /portal/logout", s.handlePortalLogout)
	mux.HandleFunc("GET /portal/me", s.handlePortalMe)
	mux.HandleFunc("GET /portal/metrics", s.handlePortalMetrics)
	mux.HandleFunc("GET /portal/fleet", s.handlePortalFleet)
	mux.HandleFunc("GET /portal/queue", s.handlePortalQueue)
	mux.HandleFunc("POST /portal/chat/completions", s.handlePortalChatCompletion)
	mux.HandleFunc("POST /portal/tokens", s.handlePortalCreateToken)
	mux.HandleFunc("POST /portal/tokens/revoke", s.handlePortalRevokeToken)
	mux.HandleFunc("GET /portal/settings", s.handlePortalGetSettings)
	mux.HandleFunc("POST /portal/settings", s.handlePortalPostSettings)
	mux.HandleFunc("GET /portal/admin/users", s.handlePortalAdminUsers)
	mux.HandleFunc("POST /portal/admin/users/invite", s.handlePortalAdminInvite)
	mux.HandleFunc("POST /portal/admin/users/{id}/suspend", s.handlePortalAdminSuspend)
	mux.HandleFunc("POST /portal/admin/users/{id}/activate", s.handlePortalAdminActivate)

	// SPA fallback (WS-14): the embedded SvelteKit build. Registered last;
	// the explicit patterns above win on conflict.
	mux.HandleFunc("GET /{rest...}", s.handlePortalStatic)

	return statusLog(s, mux)
}

// statusLog logs every failure code sent to a caller (router or portal):
// method, path, status, latency. No body content (D-I1).
func statusLog(s *Server, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: 200}
		next.ServeHTTP(sw, r)
		if sw.status >= 400 {
			s.logf("http failure: %s %s -> %d (%d ms)",
				r.Method, r.URL.Path, sw.status, time.Since(start).Milliseconds())
		}
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

// the wrapper must not break interface assertions on the wrapped writer: the
// SSE subscribe handler relies on http.Flusher to deliver headers and
// heartbeats. Regression 2026-11-11: without this, w.(http.Flusher) in
// serveSSE is nil, the stream delivers zero bytes, and the router's SSE
// rounds all time out (this broke the pool link in the 2026-11-10/11 swap
// runs and the 2026-11-11 e2e slice)
func (w *statusWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Run serves the HTTP plane on addr until ctx is cancelled. The dispatcher
// starts here and stops on shutdown.
func (s *Server) Run(ctx context.Context, addr string) error {
	s.disp.SetLogger(s.logf)
	// DESIGN-direct-intake §8: the crash-window body sweep runs before Reload,
	// while nothing can be staging.
	s.sweepBodies(ctx)
	s.disp.Start(ctx)
	// D-H2: the queue is durable - pending jobs resume the offer loop after a
	// restart (their bodies are on disk), in-flight jobs terminal-fail.
	if resumed, failed, err := s.disp.Reload(); err != nil {
		s.logf("dispatch: startup reload: %v", err)
	} else {
		s.logf("dispatch: startup reload: %d resumed, %d coordinator_restart", resumed, failed)
	}

	// Fleet restarts leave the prior fleet's routers behind in the database;
	// their class membership rows inflate the advertised member counts. A live
	// router always re-registers within seconds of the coordinator coming up
	// (D-K5 gate), so anything unseen for 5 minutes at startup+90s is stale.
	go func() {
		select {
		case <-ctx.Done():
			return
		case <-time.After(90 * time.Second):
		}
		if err := s.db.Exec(ctx, "update routers set deleted_at = now() where deleted_at is null and last_seen_at < now() - interval '300 seconds'"); err != nil {
			s.logf("gc: stale router sweep: %v", err)
		}
	}()

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("server listen %s: %w", addr, err)
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Shutdown stops the dispatcher and the server.
func (s *Server) Shutdown(ctx context.Context) error {
	// Close all subscribe sessions (unblock their writers) and all response
	// pipes (unblock any in-flight PUT).
	s.mu.Lock()
	for _, ses := range s.subs {
		ses.close()
	}
	s.mu.Unlock()
	s.pipesMu.Lock()
	for _, p := range s.pipes {
		p.close()
	}
	s.pipesMu.Unlock()
	err := s.disp.Stop(ctx)
	// Release the postgres pool last: while the dispatcher runs it may still
	// touch the database, and an open pool keeps backends attached to the
	// database, which blocks "drop database" in test teardown.
	if s.db != nil {
		s.db.Close()
	}
	return err
}

// logf writes one line to the server's log sink.
func (s *Server) logf(format string, args ...any) {
	if s.logs == nil {
		return
	}
	line := fmt.Sprintf(format, args...)
	s.logs.Write([]byte(line + "\n"))
}

// purgeBody implements dispatch.Purger (D-I2): the body file is the only body
// storage, and it is deleted on completion/failure/expiry.
func (s *Server) purgeBody(ctx context.Context, jobID string) error {
	return os.Remove(filepath.Join(s.dataDir, "jobs", jobID))
}

// sweepBodies is the startup crash-window body sweep (DESIGN-direct-intake
// §8, D-I2). A process that died between a stage's .part write and its
// rename, or between a job's terminal and its purge, left a prompt body that
// no live job owns and no terminal will purge. Every *.part goes (no stage
// survives the process), and so does every body whose queue_jobs row is
// missing or terminal. Bodies of pending/offered/running rows stay for Reload
// (resume, or a coordinator_restart terminal that purges them). If the status
// query fails, those bodies stay too; the .part files are removed anyway.
func (s *Server) sweepBodies(ctx context.Context) {
	dir := filepath.Join(s.dataDir, "jobs")
	entries, err := os.ReadDir(dir)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			s.logf("body sweep: %v", err)
		}
		return
	}
	parts, orphans := 0, 0
	var ids []string
	for _, e := range entries {
		switch name := e.Name(); {
		case e.IsDir():
		case strings.HasSuffix(name, ".part"):
			if s.sweepRemove(dir, name) {
				parts++
			}
		default:
			ids = append(ids, name)
		}
	}
	if active, err := s.activeJobIDs(ctx, ids); err != nil {
		s.logf("body sweep: job status query: %v (bodies kept)", err)
	} else {
		for _, id := range ids {
			if !active[strings.ToLower(id)] && s.sweepRemove(dir, id) {
				orphans++
			}
		}
	}
	s.logf("body sweep: removed %d .part file(s), %d orphaned body file(s)", parts, orphans)
}

// activeJobIDs returns which of ids name a pending, offered or running
// queue_jobs row (lowercase ids). A name that is not a uuid has no row.
func (s *Server) activeJobIDs(ctx context.Context, ids []string) (map[string]bool, error) {
	active := make(map[string]bool)
	var lits []string
	for _, id := range ids {
		if l := pooldb.UUID(id); l != "NULL" {
			lits = append(lits, l)
		}
	}
	if len(lits) == 0 {
		return active, nil
	}
	rows, err := s.db.Query(ctx, "select id from queue_jobs where status in ('pending', 'offered', 'running') and id in ("+
		strings.Join(lits, ", ")+")")
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		active[strings.ToLower(row)] = true
	}
	return active, nil
}

// sweepRemove deletes one file of the body dir; the error is logged by name
// (a job id), never by content.
func (s *Server) sweepRemove(dir, name string) bool {
	if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		s.logf("body sweep: %v", err)
		return false
	}
	return true
}

// --- auth helpers ---------------------------------------------------------

// short truncates a uuid for one-line log messages.
func short(s string) string {
	if len(s) > 8 {
		return s[:8]
	}
	return s
}

// authUser authenticates the bearer token: it must match a non-revoked row of
// user_tokens (hash compare, revoked_at is null, D-J2). The token
// identifies the USER; the returned user id scopes every operation.
// It also rejects SUSPENDED users (WS-13).
func (s *Server) authUser(r *http.Request) (string, error) {
	token := r.Header.Get("Authorization")
	token = strings.TrimPrefix(token, "Bearer ")
	return s.authToken(r.Context(), token)
}

// authBearerOrBasic authenticates the direct-intake surface with the one user
// token B (D-DI-5): the harness sends it as a Bearer token (authUser, the pool
// link's verifier, so invited users pass too); the browser sends it over HTTP
// Basic as base64(":" + B) or base64(B + ":" + anything). Both paths verify B
// the same way and fail with the same error (no enumeration).
func (s *Server) authBearerOrBasic(r *http.Request) (string, error) {
	user, pass, ok := r.BasicAuth()
	if !ok {
		return s.authUser(r)
	}
	if user == "" {
		return s.authToken(r.Context(), pass)
	}
	return s.authToken(r.Context(), user)
}

// authToken verifies a plaintext user token against user_tokens (shared by
// the Bearer and Basic paths).
func (s *Server) authToken(ctx context.Context, token string) (string, error) {
	tokenHash := sha256hex(token)
	q := fmt.Sprintf(`
select u.id
from user_tokens t
join users u on t.user_id = u.id
where t.token_hash = %s
  and t.revoked_at is null
  and u.status in ('invited', 'active')`,
		pooldb.S(tokenHash))
	userID, err := s.db.FirstString(ctx, q)
	if err != nil || userID == "" {
		return "", fmt.Errorf("auth: bad, revoked, or suspended token")
	}
	return userID, nil
}

// isAdmin checks if the user has the 'admin' role.
func (s *Server) isAdmin(ctx context.Context, userID string) bool {
	n, err := s.db.FirstBool(ctx, fmt.Sprintf("select 1 from users where id = %s and role = 'admin'", pooldb.UUID(userID)))
	return err == nil && n
}

// newToken generates a 64-hex opaque 256-bit token (D-J2).
func newToken() string {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		panic(err) // Should not happen with crypto/rand
	}
	return hex.EncodeToString(b)
}

func sha256hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// routerFromHeader reads and validates the X-Pool-Router-Id header and
// requires the router row to exist (the router identified itself via
// handshake/capacity earlier).
func (s *Server) routerFromHeader(r *http.Request) (string, error) {
	rid := r.Header.Get("X-Pool-Router-Id")
	if q := pooldb.UUID(rid); q == "NULL" {
		return "", fmt.Errorf("invalid router id")
	}
	n, err := s.db.Count(r.Context(), fmt.Sprintf("select count(*) from routers where id = %s", pooldb.UUID(rid)))
	if err != nil || n == 0 {
		return "", fmt.Errorf("unknown router %s", short(rid))
	}
	return rid, nil
}

// routerMustOwn requires the router row to belong to the token's user
// (the router<->user binding lives in routers.owner_id, D-H2). Returns true
// to proceed; on a foreign router it writes the 403 and returns false, so
// the caller MUST return immediately (A-sec: a 403 the caller ignores leaves
// the operation running against another user's router).
func (s *Server) routerMustOwn(w http.ResponseWriter, r *http.Request, userID, routerID string) bool {
	n, err := s.db.FirstBool(r.Context(), fmt.Sprintf(
		"select 1 from routers where id = %s and owner_id = %s", pooldb.UUID(routerID), pooldb.UUID(userID)))
	if err != nil || !n {
		http.Error(w, "router does not belong to token's owner", http.StatusForbidden)
		return false
	}
	return true
}

// maxSessionBuf caps the per-session envelope deque.
const maxSessionBuf = 4096

// session is one open /pool/subscribe for a router: a deque of pending
// envelope payloads ("data: ...\n\n" lines) plus a notify signal so the SSE
// writer wakes promptly on new envelopes (not just on the heartbeat tick).
// The long-poll reader waits on the notify signal with a timeout. A second
// connection replaces the first (MVP).
type session struct {
	routerID  string
	mu        sync.Mutex
	items     []string
	notify    chan struct{} // buffered 1; signaled on push
	closed    chan struct{}
	closeOnce sync.Once
}

func (s *Server) registerSession(routerID string) *session {
	s.mu.Lock()
	if old := s.subs[routerID]; old != nil {
		// Replace: the old connection's serve loop wakes on closed and returns.
		old.close()
	}
	ses := &session{routerID: routerID, notify: make(chan struct{}, 1), closed: make(chan struct{})}
	s.subs[routerID] = ses
	s.mu.Unlock()
	return ses
}

func (ses *session) close() {
	ses.closeOnce.Do(func() { close(ses.closed) })
}

// unregister removes the session for routerID if it is still the active
// one, and closes it (the serve loop wakes and returns).
func (s *Server) unregisterSession(routerID string, ses *session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.subs[routerID] == ses {
		delete(s.subs, routerID)
	}
	ses.close()
}

// push queues one envelope payload for the router's subscribe stream and
// signals the waiters (dropped when the buffer is full).
func (ses *session) push(payload []byte) bool {
	ses.mu.Lock()
	if len(ses.items) >= maxSessionBuf {
		ses.mu.Unlock()
		return false
	}
	ses.items = append(ses.items, string(payload))
	ses.mu.Unlock()
	select {
	case ses.notify <- struct{}{}:
	default:
	}
	return true
}

// pop returns the oldest envelope payload, or ok=false when empty.
func (ses *session) pop() (payload string, ok bool) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if len(ses.items) == 0 {
		return "", false
	}
	it := ses.items[0]
	ses.items = ses.items[1:]
	return it, true
}

// drainAll returns all currently pending envelope payloads (in order).
func (ses *session) drainAll() []string {
	var out []string
	for {
		payload, ok := ses.pop()
		if !ok {
			break
		}
		out = append(out, payload)
	}
	return out
}

// Connected implements dispatch.RouterHub.
func (s *Server) Connected(routerID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.subs[routerID]
	return ok
}

// SendEvent implements dispatch.RouterHub: queue one envelope for the
// router's subscribe stream (non-blocking; false when no open session or
// a full buffer). data is the marshaled envelope JSON; it is wrapped as
// an SSE line ("data: <json>\n\n") - serveSSE writes the deque verbatim
// and the long-poll reader strips the prefix (envelopeOf).
func (s *Server) SendEvent(routerID string, data []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	ses, ok := s.subs[routerID]
	if !ok {
		return false
	}
	return ses.push(append(append(append([]byte("data: "), data...), '\n'), '\n'))
}

// JobTerminal implements dispatch.RouterHub: deliver a terminal envelope
// (completion/error) to the job's origin - the originating router's subscribe
// stream, or for a coordinator-origin job the held harness socket's waiter -
// then close the relay pipe (D-D6 §6b.4). Close-first would lose the envelope.
func (s *Server) JobTerminal(originRouter, jobID string, data []byte) {
	if originRouter != "" {
		s.SendEvent(originRouter, data)
	} else {
		s.deliverTerminal(jobID, data)
	}
	s.closePipe(jobID)
}

// relayPipe is the in-memory relay channel for GET/PUT .../response (D-D6):
// the coordinator never stores the response bytes (D-I4), so a pipe is just a
// buffered channel of NDJSON lines with a closed signal; bounded (a stuck reader
// unblocks after 30s).
//
// lines is NEVER closed (a send evaluated on a closed channel panics, review
// H3). close() only flips the closed signal; the reader drains whatever is
// still buffered after observing it.
type relayPipe struct {
	lines     chan string
	closed    chan struct{}
	closeOnce sync.Once
}

func (p *relayPipe) send(line string) bool {
	timer := time.NewTimer(30 * time.Second)
	defer timer.Stop()
	select {
	case p.lines <- line:
		return true
	case <-p.closed:
		return false
	case <-timer.C:
		return false
	}
}

// close signals end-of-stream. Lines already in flight or buffered are still
// delivered: the reader observes closed and then drains the channel in order.
func (p *relayPipe) close() {
	p.closeOnce.Do(func() { close(p.closed) })
}

// closePipe closes the response-relay pipe for jobID and drops it from the
// map (no-op when absent; idempotent with removePipe).
func (s *Server) closePipe(jobID string) {
	s.pipesMu.Lock()
	defer s.pipesMu.Unlock()
	if p, ok := s.pipes[jobID]; ok {
		p.close()
		delete(s.pipes, jobID)
	}
}

// getPipe returns the response-relay pipe for jobID, creating it on first
// use (buffered; the coordinator never stores the bytes, D-I4/D-I4-ext).
func (s *Server) getPipe(jobID string) *relayPipe {
	s.pipesMu.Lock()
	defer s.pipesMu.Unlock()
	if p, ok := s.pipes[jobID]; ok {
		return p
	}
	p := &relayPipe{lines: make(chan string, 1024), closed: make(chan struct{})}
	s.pipes[jobID] = p
	return p
}

// removePipe drops the pipe for jobID from the map (terminal reached).
func (s *Server) removePipe(jobID string) {
	s.pipesMu.Lock()
	defer s.pipesMu.Unlock()
	delete(s.pipes, jobID)
}

// jobRow loads a queue_jobs row by id; ok=false when the job is unknown.
type jobRow struct {
	ID            string
	UserID        string
	Tag           string
	Status        string
	RequestID     string
	OriginRouter  string
	ServingRouter string
	AcceptedAt    string // "" = not accepted (gates body pull / response push)
	ConvKey       string
	CreatedAt     string
}

func (s *Server) jobRow(ctx context.Context, jobID string) (jobRow, bool) {
	var r jobRow
	rows, err := s.db.Query(ctx, fmt.Sprintf(`
select id, user_id, class_id, status, request_id, originating_router_id, serving_router_id,
       coalesce(accepted_at::text, ''), conv_key, created_at
from queue_jobs where id = %s`, pooldb.UUID(jobID)))
	if err != nil || len(rows) == 0 {
		return r, false
	}
	f := strings.Split(rows[0], ",")
	if len(f) < 10 {
		return r, false
	}
	r = jobRow{ID: f[0], UserID: f[1], Tag: f[2], Status: f[3], RequestID: f[4],
		OriginRouter: f[5], ServingRouter: f[6], AcceptedAt: f[7], ConvKey: f[8], CreatedAt: f[9]}
	return r, true
}

// writeJSON is the standard envelope of helpers for small JSON responses.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	_ = enc.Encode(v)
}
