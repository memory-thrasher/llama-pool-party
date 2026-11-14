package server

import "testing"

func TestClassParamsFromTag(t *testing.T) {
	cases := []struct {
		tag         string
		bucket, cap string
		minP, maxP  int64
	}{
		{"pool-text-xs", "xs", "text", 0, 10_000_000_000},
		{"pool-text-md", "md", "text", 25_000_000_000, 60_000_000_000},
		{"pool-text-2xl", "2xl", "text", 1_500_000_000_000, 0},
		{"pool-image-text-xs", "xs", "image-text", 0, 10_000_000_000},
		{"pool-audio-lg", "lg", "audio", 60_000_000_000, 250_000_000_000},
		{"pool-weird", "", "weird", 0, 0},
	}
	for _, c := range cases {
		bucket, cap, minP, maxP := classParamsFromTag(c.tag)
		if bucket != c.bucket || cap != c.cap || minP != c.minP || maxP != c.maxP {
			t.Errorf("classParamsFromTag(%q) = (%q, %q, %d, %d), want (%q, %q, %d, %d)",
				c.tag, bucket, cap, minP, maxP, c.bucket, c.cap, c.minP, c.maxP)
		}
	}
}
