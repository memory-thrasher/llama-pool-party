// Direct intake (WS-20/21, DESIGN-direct-intake §6): the OpenAI-compatible
// surface a GPU-less member's harness (Bearer B) or browser (Basic B) uses
// against the coordinator root. It mirrors the router's pool-class entries and
// its pool enqueue, so the harness sees the same classes, context, and
// completions either way.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"mime/multipart"
	"net/http"
	"strings"
	"time"

	"pool-coordinator/internal/pooldb"
	"pool-coordinator/protocol/go/poolproto"
)

// Version is the coordinator version (GET /props build_info).
const Version = "0.1.0-dev"

// writeOAIError writes the router's format_error_response shape
// ({"error":{"code","message","type"}}, server-common.cpp:99).
func writeOAIError(w http.ResponseWriter, code int, typ, message string) {
	writeJSON(w, code, map[string]any{"error": map[string]any{
		"code": code, "message": message, "type": typ,
	}})
}

// oaiAuth authenticates a read-surface request (Bearer or Basic B); on
// failure it writes the generic 401 and returns false.
func (s *Server) oaiAuth(w http.ResponseWriter, r *http.Request) bool {
	if _, err := s.authBearerOrBasic(r); err != nil {
		// the challenge lets a browser prompt for the token (Basic, D-DI-5)
		w.Header().Set("WWW-Authenticate", `Basic realm="llama-pool", charset="UTF-8"`)
		writeOAIError(w, http.StatusUnauthorized, "authentication_error", "unauthorized")
		return false
	}
	return true
}

// handleModels implements GET /models and GET /v1/models: every class with
// >= 1 loaded member, as the router's synthetic loaded entry
// (server-models.cpp:2667-2697). No per-user class ACL.
func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	if !s.oaiAuth(w, r) {
		return
	}
	ads, err := s.classAds(r.Context())
	if err != nil {
		s.logf("openai: models: classes query: %v", err)
		writeOAIError(w, http.StatusInternalServerError, "server_error", "classes query failed")
		return
	}
	now := time.Now().Unix()
	out := oaiModelList{Data: []oaiModel{}, Object: "list"}
	for _, a := range ads {
		// capability follows the class, not the member: an image-text class
		// advertises image input; a text-only class never does, even when its
		// members happen to be vision-capable (owner decision 2026-12-23).
		// Mirrors the router's synthesis in server-models.cpp.
		inputModalities := []string{"text"}
		if strings.HasPrefix(a.Tag, "pool-image-") {
			inputModalities = append(inputModalities, "image")
		}
		out.Data = append(out.Data, oaiModel{
			ID: a.Tag, Aliases: []string{}, Tags: []string{a.Tag},
			Object: "model", OwnedBy: "llamacpp", Created: now,
			Status:        oaiModelStatus{Value: "loaded", Args: ""},
			Architecture:  oaiArchitecture{InputModalities: inputModalities, OutputModalities: []string{"text"}},
			ContextLength: a.AdvertisedCtx,
			Meta:          oaiModelMeta{NCtx: a.AdvertisedCtx, NCtxTrain: a.AdvertisedCtx},
			Pool:          oaiModelPool{MemberCount: a.MemberCount, MinCtx: a.MinCtx, MaxCtx: a.MaxCtx},
		})
	}
	writeJSON(w, http.StatusOK, out)
}

// handleProps implements GET /props, mirroring the router's ?model= branches
// (server-models.cpp:2366-2426) non-1:1 (D-DI-4): useful stats yes, secrets
// no. connect_code is never emitted; the router-local settings carry fixed
// coordinator values. The raw model name is echoed to the caller (as the
// router does) but never logged.
func (s *Server) handleProps(w http.ResponseWriter, r *http.Request) {
	if !s.oaiAuth(w, r) {
		return
	}
	name := r.URL.Query().Get("model")
	if name == "" {
		agent := false
		writeJSON(w, http.StatusOK, oaiProps{
			Role: "router", ModelsAutoload: false,
			ModelAlias: "llama-server", ModelPath: "none",
			DefaultGenerationSettings: oaiGenerationSettings{Params: map[string]any{}, NCtx: 0},
			UISettings:                map[string]any{},
			BuildInfo:                 "pool-coordinator " + Version,
			UIAgent:                   &agent,
		})
		return
	}
	ads, err := s.classAds(r.Context())
	if err != nil {
		s.logf("openai: props: classes query: %v", err)
		writeOAIError(w, http.StatusInternalServerError, "server_error", "classes query failed")
		return
	}
	if strings.HasPrefix(name, "pool-") {
		for _, a := range ads {
			if a.Tag == name {
				n := a.AdvertisedCtx
				writeJSON(w, http.StatusOK, oaiProps{
					Role: "router", ModelsAutoload: false,
					ModelAlias: name, ModelPath: "none",
					DefaultGenerationSettings: oaiGenerationSettings{Params: map[string]any{}, NCtx: n},
					NCtx:                      &n,
					UISettings:                map[string]any{},
					BuildInfo:                 "pool-coordinator " + Version,
				})
				return
			}
		}
		// a pool- tag with no membership: the router's canonical refusal
		// (router_validate_model, server-models.cpp:2288-2293)
		writeOAIError(w, http.StatusBadRequest, "invalid_request_error", "model is not loaded")
		return
	}
	// a concrete/unknown model: the coordinator serves no concrete models
	writeOAIError(w, http.StatusBadRequest, "invalid_request_error", fmt.Sprintf("model '%s' not found", name))
}

// maxDirectBody caps a direct-intake body held in memory (D-DI-6, ~1M tokens).
const maxDirectBody = 4 << 20

// handleChatCompletions implements POST /v1/chat/completions (§6.1): a
// coordinator-origin pool job for a harness with no local router. Every
// refusal is sent before any header and stages nothing; the body reaches disk
// only after the class resolves and the row is inserted. From Register on, the
// held socket is the job's origin (relayDirect).
func (s *Server) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	userID, err := s.authUser(r)
	if err != nil {
		writeOAIError(w, http.StatusUnauthorized, "authentication_error", "unauthorized")
		return
	}
	s.serveChatCompletion(w, r, userID)
}

// handlePortalChatCompletion is the portal-session variant of the completion
// surface: the portal chat UI authenticates with the pool_session cookie (the
// logged-in user), not a bearer token, and reuses the identical job/relay logic.
func (s *Server) handlePortalChatCompletion(w http.ResponseWriter, r *http.Request) {
	userID, ok := s.portalSessionUser(w, r)
	if !ok {
		return
	}
	s.serveChatCompletion(w, r, userID)
}

// serveChatCompletion runs one chat completion for an already-authenticated
// user. Extracted from handleChatCompletions so the bearer (harness) and the
// session (portal) surfaces share a single implementation.
func (s *Server) serveChatCompletion(w http.ResponseWriter, r *http.Request, userID string) {
	body, err := readDirectBody(w, r)
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeOAIError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", "request body exceeds the 4 MB limit")
			return
		}
		writeOAIError(w, http.StatusBadRequest, "invalid_request_error", "could not read the request body")
		return
	}
	// messages stays raw: the body is staged verbatim (its bytes are the
	// conv_key), and a decode error is never surfaced (it can quote input).
	var req struct {
		Model    string            `json:"model"`
		Stream   bool              `json:"stream"`
		NCtx     int               `json:"n_ctx"`
		Messages []json.RawMessage `json:"messages"`
	}
	if json.Unmarshal(body, &req) != nil {
		writeOAIError(w, http.StatusBadRequest, "invalid_request_error", "request body is not a valid chat completion request")
		return
	}
	if len(req.Messages) == 0 {
		writeOAIError(w, http.StatusBadRequest, "invalid_request_error", "'messages' must be a non-empty array")
		return
	}

	// Class resolution, the router's refusal matrix (router_validate_model,
	// server-models.cpp:2279-2303). The raw model is echoed, never logged.
	if req.Model == "" {
		writeOAIError(w, http.StatusBadRequest, "invalid_request_error", "model name is missing from the request")
		return
	}
	if !strings.HasPrefix(req.Model, "pool-") {
		writeOAIError(w, http.StatusBadRequest, "invalid_request_error", fmt.Sprintf("model '%s' not found", req.Model))
		return
	}
	ads, err := s.classAds(r.Context())
	if err != nil {
		s.logf("direct: classes query: %v", err)
		writeOAIError(w, http.StatusBadGateway, "server_error", "pool intake failed (server_busy)")
		return
	}
	tag := ""
	for _, a := range ads {
		if a.Tag == req.Model {
			tag = a.Tag
		}
	}
	if tag == "" {
		writeOAIError(w, http.StatusBadRequest, "invalid_request_error", "model is not loaded")
		return
	}
	// The members drained since the check: the intake's class_empty, rendered
	// as the router does (pool-dispatch.cpp:740-757).
	if s.classLiveMembers(r.Context(), tag) == 0 {
		writeOAIError(w, http.StatusServiceUnavailable, "server_error",
			fmt.Sprintf("no loaded member for class %s (a model may be loading; retry shortly)", tag))
		return
	}

	convKey := sha256hex(string(body[:min(len(body), 8192)])) // == pool_conv_key (pool-classes.cpp:32-35)
	ji := poolproto.JobIntake{RequestID: r.Header.Get("X-Request-Id"), Tag: tag,
		EstPromptTokens: len(body) / 4, EstCtxNeeded: req.NCtx,
		Priority: poolproto.PriorityLive, ConvKey: &convKey}
	if pooldb.UUID(ji.RequestID) == "NULL" {
		ji.RequestID = pooldb.NewUUID()
	}
	if err := validateJobIntake(&ji); err != nil {
		writeOAIError(w, http.StatusBadRequest, "invalid_request_error", err.Error())
		return
	}
	// From the insert to Register the intake runs on a context the client
	// cannot cancel: an abort mid-intake must not fail a query after the row
	// committed and strand it as a phantom pending row (sweep never expires an
	// unregistered row; the status-filtered dedupe would 409 every retry). The
	// disconnect is handled once the relay attaches (relayDirect's
	// r.Context().Done() arm fails the job client_disconnected).
	ictx := context.WithoutCancel(r.Context())
	jobID, dup, err := s.insertDirectJob(ictx, userID, ji)
	if err != nil {
		if jobID != "" {
			// the insert may have committed: terminal-fail it (a missing row
			// is a no-op), no phantom pending
			s.failDirectIntake(ictx, w, jobID, "insert", err)
			return
		}
		s.logf("direct: insert job: %v", err)
		writeOAIError(w, http.StatusBadGateway, "server_error", "pool intake failed (server_busy)")
		return
	}
	if dup {
		s.logf("direct: duplicate request_id %s for user %s (job active)", short(ji.RequestID), short(userID))
		writeOAIError(w, http.StatusConflict, "duplicate_request", "duplicate request already accepted")
		return
	}

	term, pipe := s.addWaiter(jobID)
	defer s.dropWaiter(jobID)
	defer s.closePipe(jobID)
	if err := s.stageBody(jobID, body); err != nil {
		s.failDirectIntake(ictx, w, jobID, "stage body", err)
		return
	}
	if err := s.disp.Register(jobID); err != nil {
		s.failDirectIntake(ictx, w, jobID, "register", err)
		return
	}
	s.logf("direct: user %s tag %s -> job %s (%d bytes, est_ctx %d, stream %t)",
		short(userID), tag, jobID, len(body), req.NCtx, req.Stream)
	s.relayDirect(w, r, jobID, req.Stream, term, pipe)
}

// readDirectBody reads the request body into memory under the 4 MB cap. A
// multipart (file-like) upload carries the request JSON as its first part.
func readDirectBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	r.Body = http.MaxBytesReader(w, r.Body, maxDirectBody)
	mt, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err == nil && strings.HasPrefix(mt, "multipart/") {
		part, err := multipart.NewReader(r.Body, params["boundary"]).NextPart()
		if err != nil {
			return nil, err
		}
		body, err := io.ReadAll(part)
		if err != nil {
			return nil, err
		}
		// Drain the rest (closing boundary, any later part) to EOF, still
		// under the cap: net/http starts the background read that cancels
		// r.Context() on a disconnect only once the body hit EOF, and its own
		// discard at the first response write stops at 256 KB, so a larger
		// undrained remainder never sees its queued harness leave.
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			return nil, err
		}
		return body, nil
	}
	return io.ReadAll(r.Body)
}

// insertDirectJob inserts a coordinator-origin job (originating_router_id
// NULL). A re-sent request_id is status-filtered, unlike the router path's
// dedupeExisting (D-DI-1): against an active job it is a duplicate (dup=true,
// never a second socket on a live job); against a finished one the id is
// released and the request is served as a new job.
//
// An insert or confirm error also returns the attempted job id: the insert
// may have committed (the confirm failed, or the commit's reply was lost), so
// the caller must terminal-fail that id (FailJob is a no-op on a missing row).
func (s *Server) insertDirectJob(ctx context.Context, userID string, ji poolproto.JobIntake) (string, bool, error) {
	for attempt := 0; attempt < 2; attempt++ {
		jobID := pooldb.NewUUID()
		if err := s.insertJob(ctx, userID, "", ji, jobID); err != nil {
			return jobID, false, err
		}
		inserted, err := s.confirmInsert(ctx, jobID)
		if err != nil {
			return jobID, false, err
		}
		if inserted == 1 {
			return jobID, false, nil
		}
		if err := s.db.Exec(ctx, fmt.Sprintf(`
update queue_jobs set request_id = null
where user_id = %s and request_id = %s and status not in ('pending', 'offered', 'running')`,
			pooldb.UUID(userID), pooldb.UUID(ji.RequestID))); err != nil {
			return "", false, err
		}
	}
	return "", true, nil
}

// confirmDirectInsert counts the row of a just-inserted direct job: 1 = it
// landed, 0 = its request_id conflicted (the Server.confirmInsert default).
func (s *Server) confirmDirectInsert(ctx context.Context, jobID string) (int, error) {
	return s.db.Count(ctx, "select count(*) from queue_jobs where id = "+pooldb.UUID(jobID))
}

// failDirectIntake terminal-fails a direct job whose intake broke between its
// insert and Register (status failed + records row + body purge, no phantom
// pending row) and returns the router's retryable 502 (stock pi retries it).
// The body is also purged here directly: the server owns the body path and
// the purge is idempotent, so a FailJob that fails too (dispatcher stopping,
// a DB blip) does not leave the staged prompt on disk until the next start.
func (s *Server) failDirectIntake(ctx context.Context, w http.ResponseWriter, jobID, what string, err error) {
	s.logf("direct: job %s %s: %v", jobID, what, err)
	if ferr := s.disp.FailJob(jobID, poolproto.ErrorOther, "direct intake failed before queueing (server_busy)"); ferr != nil {
		s.logf("direct: job %s fail after %s: %v", jobID, what, ferr)
	}
	if perr := s.purgeBody(ctx, jobID); perr != nil && !errors.Is(perr, fs.ErrNotExist) {
		s.logf("direct: job %s purge after %s: %v", jobID, what, perr)
	}
	writeOAIError(w, http.StatusBadGateway, "server_error", "pool intake failed (server_busy)")
}
