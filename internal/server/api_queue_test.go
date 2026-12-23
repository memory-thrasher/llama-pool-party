package server

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"pool-coordinator/internal/pooldb"
)

func bip39Set() map[string]bool {
	m := make(map[string]bool, len(bip39Words))
	for _, w := range bip39Words {
		m[w] = true
	}
	return m
}

// The same token hash must always map to the same three words, or a user's panel
// would rename itself on every refresh.
func TestDerivePseudonym_Deterministic(t *testing.T) {
	h := strings.Repeat("ab", 32)
	if a, b := derivePseudonym(h), derivePseudonym(h); a != b {
		t.Fatalf("pseudonym not deterministic: %q != %q", a, b)
	}
}

func TestDerivePseudonym_Format(t *testing.T) {
	valid := bip39Set()
	for _, h := range []string{"", strings.Repeat("0", 64), strings.Repeat("f", 64)} {
		name := derivePseudonym(h)
		words := strings.Split(name, " ")
		if len(words) != 3 {
			t.Fatalf("expected 3 words for hash %q, got %d: %q", h, len(words), name)
		}
		for _, w := range words {
			if !valid[w] {
				t.Fatalf("word %q (from %q) is not a BIP39 word", w, name)
			}
		}
	}
}

// Distinct users must get distinct names. With 2048^3 combinations a collision
// across 100 samples is vanishingly unlikely; allow one to keep the test stable.
func TestDerivePseudonym_Distinct(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 100; i++ {
		seen[derivePseudonym(fmt.Sprintf("%064x", i))] = true
	}
	if len(seen) < 99 {
		t.Fatalf("expected ~100 distinct pseudonyms from 100 hashes, got %d", len(seen))
	}
}

// sha256 avalanche: a one-character change in the hash must change the name, so
// two tokens cannot accidentally share a panel identity.
func TestDerivePseudonym_Avalanche(t *testing.T) {
	base := strings.Repeat("a", 64)
	alt := "b" + strings.Repeat("a", 63)
	if derivePseudonym(base) == derivePseudonym(alt) {
		t.Fatalf("one-character hash change did not change the pseudonym")
	}
}

// GET /portal/queue returns one pseudonymous panel per queued user, ordered by
// priority score, with jobs in dispatch-relevant order and no user identity.
func TestPortalQueue_Panels(t *testing.T) {
	env := newE2E(t)
	ctx := context.Background()

	userA, tokenA := setupAuthUser(t, env, "queue-a@example.com", "Queue A", "member", "active")
	userB, _ := setupAuthUser(t, env, "queue-b@example.com", "Queue B", "member", "active")

	// User A: one urgent job (rank -2), created 30s ago.
	jobA := pooldb.NewUUID()
	must(t, env.db.Exec(ctx, fmt.Sprintf(`
insert into queue_jobs (id, user_id, class_id, priority, est_prompt_tokens, est_ctx_needed,
                        status, priority_rank, created_at)
values (%s, %s, 'pool-text-md', 'live', 128, 2048, 'pending', -2, now() - interval '30 seconds')`,
		pooldb.UUID(jobA), pooldb.UUID(userA))))

	// User B: two normal jobs - rank 0 (offered, older) and rank 1 (pending, newer).
	jobB0 := pooldb.NewUUID()
	jobB1 := pooldb.NewUUID()
	must(t, env.db.Exec(ctx, fmt.Sprintf(`
insert into queue_jobs (id, user_id, class_id, priority, est_prompt_tokens, est_ctx_needed,
                        status, priority_rank, created_at)
values (%s, %s, 'pool-text-md', 'live', 128, 2048, 'offered', 0, now() - interval '60 seconds'),
       (%s, %s, 'pool-text-md', 'batch', 128, 2048, 'pending', 1, now() - interval '10 seconds')`,
		pooldb.UUID(jobB0), pooldb.UUID(userB),
		pooldb.UUID(jobB1), pooldb.UUID(userB))))

	_, cookie := portalLogin(t, env.baseURL, tokenA)
	resp, raw := portalDo(t, "GET", env.baseURL+"/portal/queue", cookie, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("/portal/queue: got %d want 200: %s", resp.StatusCode, raw)
	}

	var qr struct {
		Panels []struct {
			Name  string `json:"name"`
			Score int    `json:"score"`
			Jobs  []struct {
				Tier     string `json:"tier"`
				Rank     int    `json:"rank"`
				WaitingS int64  `json:"waiting_s"`
				JobRef   string `json:"job"`
			} `json:"jobs"`
		} `json:"panels"`
	}
	if err := json.Unmarshal([]byte(raw), &qr); err != nil {
		t.Fatalf("bad queue json: %v", err)
	}

	if len(qr.Panels) != 2 {
		t.Fatalf("panels: got %d want 2", len(qr.Panels))
	}
	// Most urgent panel first: user A (score -2), then user B (score 0).
	if qr.Panels[0].Score != -2 {
		t.Fatalf("panel[0] score: got %d want -2", qr.Panels[0].Score)
	}
	if len(qr.Panels[0].Jobs) != 1 || qr.Panels[0].Jobs[0].Rank != -2 || qr.Panels[0].Jobs[0].Tier != "live" {
		t.Fatalf("panel[0] jobs: %+v", qr.Panels[0].Jobs)
	}
	if qr.Panels[1].Score != 0 {
		t.Fatalf("panel[1] score: got %d want 0", qr.Panels[1].Score)
	}
	if len(qr.Panels[1].Jobs) != 2 || qr.Panels[1].Jobs[0].Rank != 0 || qr.Panels[1].Jobs[1].Rank != 1 {
		t.Fatalf("panel[1] jobs not in rank order: %+v", qr.Panels[1].Jobs)
	}

	// Pseudonyms are three BIP39 words and distinct between the two users.
	valid := bip39Set()
	seenNames := map[string]bool{}
	for _, p := range qr.Panels {
		words := strings.Split(p.Name, " ")
		if len(words) != 3 {
			t.Fatalf("panel name not 3 words: %q", p.Name)
		}
		for _, w := range words {
			if !valid[w] {
				t.Fatalf("panel name word %q is not BIP39", w)
			}
		}
		seenNames[p.Name] = true
	}
	if len(seenNames) != 2 {
		t.Fatalf("expected 2 distinct pseudonyms, got %d", len(seenNames))
	}

	// Privacy: no user identity (email, display name, or UUID) leaks into the payload.
	if strings.Contains(raw, "queue-a@example.com") || strings.Contains(raw, "Queue A") ||
		strings.Contains(raw, userA) || strings.Contains(raw, userB) {
		t.Fatalf("queue payload leaked user identity: %s", raw)
	}

	// No cookie -> 401.
	respNo, _ := portalDo(t, "GET", env.baseURL+"/portal/queue", "", nil)
	if respNo.StatusCode != 401 {
		t.Fatalf("no cookie: got %d want 401", respNo.StatusCode)
	}
}