// Direct intake (WS-20, DESIGN-direct-intake §6.2-6.4): the OpenAI-compatible
// read surface a GPU-less member's harness (Bearer B) or browser (Basic B)
// uses against the coordinator root. It mirrors the router's pool-class
// entries so the harness sees the same classes and context either way.
package server

import (
	"fmt"
	"net/http"
	"strings"
	"time"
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
		out.Data = append(out.Data, oaiModel{
			ID: a.Tag, Aliases: []string{}, Tags: []string{a.Tag},
			Object: "model", OwnedBy: "llamacpp", Created: now,
			Status:        oaiModelStatus{Value: "loaded", Args: ""},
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
