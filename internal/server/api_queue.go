package server

// The queue read surface. GET /portal/queue (cookie session, any authenticated
// member) returns the live job queue broken into one panel per user who has
// queued work, ordered by each user's priority score.
//
// Privacy: panels are pseudonymous. A user's name is three BIP39 words derived
// deterministically from the sha256 hash of their oldest token, so the same user
// always gets the same name and only someone holding that user's raw token can
// compute the hash to confirm a match. No user_id, email, display name, prompt
// content, or class is exposed - only tier, priority rank, wait, and a short job
// reference.

import (
	"crypto/sha256"
	"encoding/binary"
	_ "embed"
	"net/http"
	"sort"
	"strconv"
	"strings"
)

//go:embed english_bip39.txt
var bip39WordlistRaw string

// bip39Words is the parsed BIP39 english list (2048 words). Populated at init.
var bip39Words []string

func init() {
	bip39Words = strings.Fields(bip39WordlistRaw)
	// BIP39 english is defined as exactly 2048 words; anything else means the
	// embedded list is corrupt and names would collide unpredictably.
	if len(bip39Words) != 2048 {
		panic("server: english_bip39.txt must contain exactly 2048 words, got " + strconv.Itoa(len(bip39Words)))
	}
}

// queuePseudonymSalt binds the derivation to this feature so a token hash reused
// elsewhere cannot produce the same name.
const queuePseudonymSalt = "pool-queue-v1:"

// derivePseudonym maps a user's token_hash (sha256 hex, as stored) to three
// BIP39 words. Deterministic: the same hash always yields the same name. The
// three draws are independent 32-bit slices of one salted sha256, taken mod the
// wordlist length.
func derivePseudonym(tokenHash string) string {
	h := sha256.Sum256([]byte(queuePseudonymSalt + tokenHash))
	const n = 2048
	w0 := binary.LittleEndian.Uint32(h[0:4]) % n
	w1 := binary.LittleEndian.Uint32(h[4:8]) % n
	w2 := binary.LittleEndian.Uint32(h[8:12]) % n
	return bip39Words[w0] + " " + bip39Words[w1] + " " + bip39Words[w2]
}

type queueJob struct {
	Tier     string `json:"tier"`      // live | batch
	Rank     int    `json:"rank"`      // priority_rank (lower = higher priority)
	WaitingS int64  `json:"waiting_s"` // seconds since the job was created
	JobRef   string `json:"job"`       // first 8 hex of the job UUID
}

type queuePanel struct {
	Name  string     `json:"name"` // three-word pseudonym
	Score int        `json:"score"`
	Jobs  []queueJob `json:"jobs"` // priority order: rank asc, then oldest first
}

type queueResp struct {
	Panels []queuePanel `json:"panels"`
}

// queuePanelJobCap bounds the jobs shown per panel so a pathological queue
// cannot blow up the response.
const queuePanelJobCap = 200

func (s *Server) handlePortalQueue(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.portalSessionUser(w, r); !ok {
		return
	}
	ctx := r.Context()

	// One row per queued job (pending+offered), carrying the user's oldest token
	// hash and the job's tier/rank/wait/ref. Ordered rank asc then oldest first so
	// per-user grouping preserves dispatch-relevant order.
	rows, err := s.db.Query(ctx, `
select format('%s' || chr(1) || '%s' || chr(1) || '%s' || chr(1) || '%s' || chr(1) || '%s' || chr(1) || '%s',
       u.id,
       coalesce((select ut.token_hash from user_tokens ut
                 where ut.user_id = u.id order by ut.created_at asc limit 1), ''),
       qj.priority,
       qj.priority_rank,
       (extract(epoch from (now() - qj.created_at))::bigint),
       left(qj.id::text, 8))
from queue_jobs qj
join users u on u.id = qj.user_id
where qj.status in ('pending','offered')
order by qj.priority_rank asc, qj.created_at asc`)
	if err != nil {
		http.Error(w, "queue: query", http.StatusInternalServerError)
		return
	}

	type userAcc struct {
		tokenHash string
		score     int
		jobs      []queueJob
	}
	byUser := map[string]*userAcc{}
	order := []string{} // user ids in first-seen order (already rank-sorted)

	for _, row := range rows {
		p := strings.Split(row, "\x01")
		if len(p) < 6 {
			continue
		}
		uid, tokHash, tier := p[0], p[1], p[2]
		rank, rerr := strconv.Atoi(strings.TrimSpace(p[3]))
		if rerr != nil {
			continue
		}
		wait, werr := strconv.ParseInt(strings.TrimSpace(p[4]), 10, 64)
		if werr != nil {
			wait = 0
		}
		acc := byUser[uid]
		if acc == nil {
			acc = &userAcc{tokenHash: tokHash, score: rank}
			byUser[uid] = acc
			order = append(order, uid)
		} else if rank < acc.score {
			acc.score = rank
		}
		if len(acc.jobs) < queuePanelJobCap {
			acc.jobs = append(acc.jobs, queueJob{Tier: tier, Rank: rank, WaitingS: wait, JobRef: p[5]})
		}
	}

	resp := queueResp{Panels: []queuePanel{}}
	for _, uid := range order {
		acc := byUser[uid]
		name := derivePseudonym(acc.tokenHash)
		resp.Panels = append(resp.Panels, queuePanel{Name: name, Score: acc.score, Jobs: acc.jobs})
	}

	// Most urgent panel first; ties broken by name for a stable render.
	sort.SliceStable(resp.Panels, func(i, j int) bool {
		if resp.Panels[i].Score != resp.Panels[j].Score {
			return resp.Panels[i].Score < resp.Panels[j].Score
		}
		return resp.Panels[i].Name < resp.Panels[j].Name
	})

	writeJSON(w, http.StatusOK, resp)
}