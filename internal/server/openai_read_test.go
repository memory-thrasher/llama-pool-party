package server

// WS-20: the direct-intake read surface (DESIGN-direct-intake §5, §6.2-6.4).
// GET /models, GET /v1/models and GET /props are golden-compared against the
// router's pool-class shapes (testdata/ws20), authenticate the one user token
// B over Bearer and HTTP Basic with one generic 401, and /props carries no
// connect_code, auth creds, or prompt data.

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"pool-coordinator/internal/pooldb"
	"pool-coordinator/protocol/go/poolproto"
)

// oaiGet issues a GET with the given Authorization header ("" = none).
func oaiGet(t *testing.T, url, authz string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequest("GET", url, nil)
	must(t, err)
	if authz != "" {
		req.Header.Set("Authorization", authz)
	}
	res, err := http.DefaultClient.Do(req)
	must(t, err)
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	must(t, err)
	return res.StatusCode, res.Header, b
}

func basicAuthz(userpass string) string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(userpass))
}

// ws20Classes builds the advertisement the golden fixtures describe
// (testdata/ws20/README.md): pool-text-md (32768 + 131072), pool-text-sm
// (8192), and pool-text-xl whose only member is excluded (not advertised).
func ws20Classes(t *testing.T, env *e2eEnv) {
	t.Helper()
	ctx := context.Background()
	frA := NewFakeRouter(env.baseURL, env.token, "ws20-a", "ws20-a")
	frA.LoadModel("md-a", []string{"pool-text-md"}, 32768, 1, 0, poolproto.ModelLoaded)
	frA.LoadModel("sm-a", []string{"pool-text-sm"}, 8192, 1, 0, poolproto.ModelLoaded)
	frA.LoadModel("img-a", []string{"pool-image-text-md"}, 262144, 1, 0, poolproto.ModelLoaded)
	must(t, frA.Connect(ctx))
	frB := NewFakeRouter(env.baseURL, env.token, "ws20-b", "ws20-b")
	frB.LoadModel("md-b", []string{"pool-text-md"}, 131072, 1, 0, poolproto.ModelLoaded)
	frB.LoadModel("xl-b", []string{"pool-text-xl"}, 65536, 1, 0, poolproto.ModelExcluded)
	must(t, frB.Connect(ctx))
}

func loadFixture(t *testing.T, name string, v any) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "ws20", name))
	must(t, err)
	must(t, json.Unmarshal(b, v))
}

// ws20RouterLocal are the router-local /props keys: present in both shapes,
// fixed coordinator values (compared for presence, not value).
var ws20RouterLocal = []string{"max_instances", "models_autoload", "ui_settings", "build_info",
	"cors_proxy_enabled", "ui_agent"}

// compareProps golden-compares a coordinator /props against the router's: the
// same key set, and every non-router-local value equal.
func compareProps(t *testing.T, what string, got, want map[string]any) {
	t.Helper()
	gk, wk := keysOf(got), keysOf(want)
	if !slices.Equal(gk, wk) {
		t.Fatalf("%s: keys = %v, router has %v", what, gk, wk)
	}
	for k, w := range want {
		if slices.Contains(ws20RouterLocal, k) {
			continue
		}
		if !reflect.DeepEqual(got[k], w) {
			t.Fatalf("%s: %s = %v, router has %v", what, k, got[k], w)
		}
	}
	if got["models_autoload"] != false {
		t.Fatalf("%s: models_autoload = %v, want false", what, got["models_autoload"])
	}
	if got["build_info"] != "pool-coordinator "+Version {
		t.Fatalf("%s: build_info = %v, want the coordinator version", what, got["build_info"])
	}
}

func keysOf(m map[string]any) []string {
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	slices.Sort(ks)
	return ks
}

// TestOpenAIRead_Golden: the pool entries of GET /models and GET /v1/models
// (ignoring created) and GET /props?model=<class> / GET /props match the
// router's shapes for the same advertisement; connect_code is dropped.
func TestOpenAIRead_Golden(t *testing.T) {
	env := newE2E(t)
	ws20Classes(t, env)
	bearer := "Bearer " + env.token

	var want []map[string]any
	loadFixture(t, "router_models_pool.json", &want)
	for _, path := range []string{"/models", "/v1/models"} {
		st, hdr, body := oaiGet(t, env.baseURL+path, bearer)
		if st != http.StatusOK {
			t.Fatalf("GET %s = %d: %s", path, st, body)
		}
		if ct := hdr.Get("Content-Type"); ct != "application/json" {
			t.Fatalf("GET %s content-type = %q", path, ct)
		}
		var got struct {
			Data   []map[string]any `json:"data"`
			Object string           `json:"object"`
		}
		must(t, json.Unmarshal(body, &got))
		if got.Object != "list" {
			t.Fatalf("GET %s object = %q, want list", path, got.Object)
		}
		byID := map[string]map[string]any{}
		now := float64(time.Now().Unix())
		for _, e := range got.Data {
			// created is the request time (the router sets it too); ignored
			c, ok := e["created"].(float64)
			if !ok || c < now-60 || c > now+60 {
				t.Fatalf("GET %s: created = %v, want ~now", path, e["created"])
			}
			delete(e, "created")
			byID[e["id"].(string)] = e
		}
		if len(byID) != len(want) {
			t.Fatalf("GET %s: %d entries %v, want %d (the excluded-only class is not listed)",
				path, len(byID), keysOfEntries(byID), len(want))
		}
		for _, w := range want {
			delete(w, "created")
			id := w["id"].(string)
			if !reflect.DeepEqual(byID[id], w) {
				gb, _ := json.Marshal(byID[id])
				wb, _ := json.Marshal(w)
				t.Fatalf("GET %s %s:\n got    %s\n router %s", path, id, gb, wb)
			}
		}
		t.Logf("GET %s: %d pool entries match the router golden", path, len(want))
	}

	// GET /props?model=<class>: synthetic props, n_ctx = advertised_ctx.
	st, _, body := oaiGet(t, env.baseURL+"/props?model=pool-text-md&autoload=false", bearer)
	if st != http.StatusOK {
		t.Fatalf("GET /props?model=pool-text-md = %d: %s", st, body)
	}
	var gotClass, wantClass map[string]any
	must(t, json.Unmarshal(body, &gotClass))
	loadFixture(t, "router_props_class.json", &wantClass)
	compareProps(t, "props?model=pool-text-md", gotClass, wantClass)
	if gotClass["n_ctx"] != float64(131072) {
		t.Fatalf("props n_ctx = %v, want advertised_ctx 131072", gotClass["n_ctx"])
	}
	t.Logf("GET /props?model=pool-text-md matches the router golden: %s", strings.TrimSpace(string(body)))

	// GET /props (no model): the router-level shape minus connect_code.
	st, _, body = oaiGet(t, env.baseURL+"/props", bearer)
	if st != http.StatusOK {
		t.Fatalf("GET /props = %d: %s", st, body)
	}
	var gotRoot, wantRoot map[string]any
	must(t, json.Unmarshal(body, &gotRoot))
	loadFixture(t, "router_props_root.json", &wantRoot)
	if _, ok := wantRoot["connect_code"]; !ok {
		t.Fatal("fixture: the router root props must carry connect_code")
	}
	delete(wantRoot, "connect_code") // the one router key the coordinator must drop
	compareProps(t, "props (no model)", gotRoot, wantRoot)
	if gotRoot["role"] != "router" {
		t.Fatalf("props role = %v", gotRoot["role"])
	}
	if dgs, _ := gotRoot["default_generation_settings"].(map[string]any); dgs["n_ctx"] != float64(0) {
		t.Fatalf("props default_generation_settings.n_ctx = %v, want 0", dgs["n_ctx"])
	}
	t.Logf("GET /props matches the router golden minus connect_code: %s", strings.TrimSpace(string(body)))
}

func keysOfEntries(m map[string]map[string]any) []string {
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	slices.Sort(ks)
	return ks
}

// TestOpenAIRead_PropsErrors: the router's refusals for a model that is not
// an advertised class, in the format_error_response shape.
func TestOpenAIRead_PropsErrors(t *testing.T) {
	env := newE2E(t)
	ws20Classes(t, env)
	bearer := "Bearer " + env.token
	cases := []struct{ model, message string }{
		{"llama-3-8b", "model 'llama-3-8b' not found"}, // concrete id
		{"pool-text-xl", "model is not loaded"},        // only an excluded member
		{"pool-text-nope", "model is not loaded"},      // no membership at all
	}
	for _, c := range cases {
		st, _, body := oaiGet(t, env.baseURL+"/props?model="+url.QueryEscape(c.model), bearer)
		if st != http.StatusBadRequest {
			t.Fatalf("props?model=%s = %d, want 400: %s", c.model, st, body)
		}
		var got struct {
			Error struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
				Type    string `json:"type"`
			} `json:"error"`
		}
		must(t, json.Unmarshal(body, &got))
		if got.Error.Code != 400 || got.Error.Message != c.message || got.Error.Type != "invalid_request_error" {
			t.Fatalf("props?model=%s error = %+v, want 400 %q invalid_request_error", c.model, got.Error, c.message)
		}
	}
}

// TestOpenAIRead_Auth: B is accepted over Bearer (harness) and Basic
// (browser, ":"+B or B+":"[+any]) on every read route; invited users pass
// (parity with the pool link); revoked, suspended, wrong, malformed and
// missing credentials all get the same generic 401 with a Basic challenge.
func TestOpenAIRead_Auth(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	ws20Classes(t, env)

	_, active := setupAuthUser(t, env, "ws20-active@example.com", "WS20 Active", "member", "active")
	_, invited := setupAuthUser(t, env, "ws20-invited@example.com", "WS20 Invited", "member", "invited")
	_, suspended := setupAuthUser(t, env, "ws20-susp@example.com", "WS20 Susp", "member", "suspended")
	revokedID, revoked := setupAuthUser(t, env, "ws20-rev@example.com", "WS20 Rev", "member", "active")
	must(t, env.db.Exec(ctx, "update user_tokens set revoked_at = now() where user_id = "+pooldb.UUID(revokedID)))

	good := []struct{ name, authz string }{
		{"bearer active", "Bearer " + active},
		{"basic :B active", basicAuthz(":" + active)},
		{"basic B: active", basicAuthz(active + ":")},
		{"basic B:any active", basicAuthz(active + ":anything")},
		{"bearer invited", "Bearer " + invited},
		{"basic invited", basicAuthz(":" + invited)},
	}
	bad := []struct{ name, authz string }{
		{"none", ""},
		{"bearer wrong", "Bearer " + newToken()},
		{"basic wrong", basicAuthz(":" + newToken())},
		{"bearer revoked", "Bearer " + revoked},
		{"basic revoked", basicAuthz(":" + revoked)},
		{"bearer suspended", "Bearer " + suspended},
		{"basic suspended", basicAuthz(suspended + ":")},
		{"basic empty", basicAuthz(":")},
		{"basic no colon", "Basic " + base64.StdEncoding.EncodeToString([]byte(active))},
	}
	paths := []string{"/models", "/v1/models", "/props", "/props?model=pool-text-md"}
	var generic []byte
	for _, p := range paths {
		for _, c := range good {
			if st, _, body := oaiGet(t, env.baseURL+p, c.authz); st != http.StatusOK {
				t.Fatalf("%s %s = %d, want 200: %s", c.name, p, st, body)
			}
		}
		for _, c := range bad {
			st, hdr, body := oaiGet(t, env.baseURL+p, c.authz)
			if st != http.StatusUnauthorized {
				t.Fatalf("%s %s = %d, want 401: %s", c.name, p, st, body)
			}
			if !strings.HasPrefix(hdr.Get("WWW-Authenticate"), "Basic ") {
				t.Fatalf("%s %s: WWW-Authenticate = %q, want a Basic challenge", c.name, p, hdr.Get("WWW-Authenticate"))
			}
			if generic == nil {
				generic = body
			} else if string(body) != string(generic) {
				t.Fatalf("%s %s: 401 body %q differs from %q (enumeration)", c.name, p, body, generic)
			}
		}
	}
	t.Logf("auth: %d accepted x %d routes -> 200; %d rejected x %d routes -> 401 %s",
		len(good), len(paths), len(bad), len(paths), strings.TrimSpace(string(generic)))
}

// TestOpenAIRead_PropsNoSecrets: with a job queued whose prompt carries a
// canary, /props (with and without a class) and /models emit no
// connect_code, no auth-cred-shaped key, not the caller's token or its hash,
// and no prompt data; a model name carrying the canary is echoed in the 400
// (as the router does) but never logged.
func TestOpenAIRead_PropsNoSecrets(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()
	ws20Classes(t, env)
	_, token := setupAuthUser(t, env, "ws20-nosec@example.com", "WS20 NoSec", "member", "active")

	// a queued job whose staged body carries the canary
	fr := NewFakeRouter(env.baseURL, env.token, "ws20-q", "ws20-q")
	fr.LoadModel("md-q", []string{"pool-text-md"}, 32768, 1, 1, poolproto.ModelLoaded) // busy: never offered
	must(t, fr.Connect(ctx))
	canary := makeCanary40(t)
	prompt := []byte(`{"model":"pool-text-md","messages":[{"role":"user","content":"` + canary + `"}]}`)
	_, err := fr.Intake(ctx, pooldb.NewUUID(), "pool-text-md", 64, 0, nil, prompt)
	must(t, err)

	forbidden := []string{"connect", "token", "secret", "password", "cred", "key", "auth", "prompt", "messages"}
	var walk func(path string, v any)
	walk = func(path string, v any) {
		switch x := v.(type) {
		case map[string]any:
			for k, vv := range x {
				for _, f := range forbidden {
					if strings.Contains(strings.ToLower(k), f) {
						t.Fatalf("%s: secret-shaped key %q", path, k)
					}
				}
				walk(path+"."+k, vv)
			}
		case []any:
			for i, vv := range x {
				walk(fmt.Sprintf("%s[%d]", path, i), vv)
			}
		}
	}
	for _, p := range []string{"/props", "/props?model=pool-text-md", "/models", "/v1/models"} {
		for _, authz := range []string{"Bearer " + token, basicAuthz(":" + token)} {
			st, _, body := oaiGet(t, env.baseURL+p, authz)
			if st != http.StatusOK {
				t.Fatalf("GET %s = %d: %s", p, st, body)
			}
			for _, leak := range []string{canary, token, sha256hex(token), "connect_code"} {
				if strings.Contains(string(body), leak) {
					t.Fatalf("GET %s leaks %q: %s", p, leak[:min(len(leak), 12)], body)
				}
			}
			var v any
			must(t, json.Unmarshal(body, &v))
			walk(p, v)
		}
	}

	// the raw model name is a body substring on the POST path: echoed to the
	// caller like the router, never logged
	st, _, body := oaiGet(t, env.baseURL+"/props?model="+canary, "Bearer "+token)
	if st != http.StatusBadRequest || !strings.Contains(string(body), canary) {
		t.Fatalf("props?model=<canary> = %d %s, want 400 echoing the name", st, body)
	}
	if strings.Contains(env.logs.String(), canary) {
		t.Fatal("canary found in coordinator logs (D-I1)")
	}
	t.Logf("no-secret: /props, /props?model=pool-text-md, /models, /v1/models x {Bearer, Basic}: " +
		"no connect_code, no cred-shaped key, no token/hash, no prompt canary; canary absent from logs")
}
