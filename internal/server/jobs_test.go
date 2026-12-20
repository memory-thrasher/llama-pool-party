package server

import (
	"testing"

	"pool-coordinator/protocol/go/poolproto"
)

// TestValidateJobIntake_PriorityRankClamp pins the WS-28 intake clamp: an
// out-of-range priority_rank is clamped to [-1000000, 1000000] and never
// rejected (design Sec.3/Sec.7.4); in-range values and nil pass through
// unchanged. This is the single clamp point on the pool path.
func TestValidateJobIntake_PriorityRankClamp(t *testing.T) {
	mk := func(rank *int) poolproto.JobIntake {
		return poolproto.JobIntake{
			RequestID:       "8f2c9e4a-1b3d-4c5e-9f0a-2d4b6c8e0f1a",
			Tag:             "pool-text-md",
			EstPromptTokens: 100,
			EstCtxNeeded:    1000,
			Priority:        poolproto.PriorityLive,
			PriorityRank:    rank,
		}
	}
	cases := []struct {
		name string
		rank *int
		want *int
	}{
		{"nil passes through", nil, nil},
		{"zero is preserved", ws28Int(0), ws28Int(0)},
		{"in-range negative preserved", ws28Int(-100), ws28Int(-100)},
		{"in-range positive preserved", ws28Int(100), ws28Int(100)},
		{"boundary -1000000 preserved", ws28Int(-1000000), ws28Int(-1000000)},
		{"boundary +1000000 preserved", ws28Int(1000000), ws28Int(1000000)},
		{"-5000000 clamps to -1000000", ws28Int(-5000000), ws28Int(-1000000)},
		{"+5000000 clamps to +1000000", ws28Int(5000000), ws28Int(1000000)},
		{"-1000001 clamps to -1000000", ws28Int(-1000001), ws28Int(-1000000)},
		{"+1000001 clamps to +1000000", ws28Int(1000001), ws28Int(1000000)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ji := mk(tc.rank)
			if err := validateJobIntake(&ji); err != nil {
				t.Fatalf("validateJobIntake: %v", err)
			}
			if (ji.PriorityRank == nil) != (tc.want == nil) {
				t.Fatalf("PriorityRank nil-ness = %v, want %v", ji.PriorityRank != nil, tc.want != nil)
			}
			if ji.PriorityRank != nil && *ji.PriorityRank != *tc.want {
				t.Fatalf("PriorityRank = %d, want %d", *ji.PriorityRank, *tc.want)
			}
		})
	}
}

func ws28Int(v int) *int { return &v }
