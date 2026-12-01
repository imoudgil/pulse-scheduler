package dispatcher

import (
	"math/rand/v2"
	"testing"
	"time"
)

// TestBackoffFullJitterBounds samples the real jittered backoff and checks the full-jitter contract: every delay
// lies in [0, min(max, base*2^attempt)], the ceiling doubles per attempt until capped, and samples actually spread
// across the whole interval (not a fixed or "equal jitter" delay).
func TestBackoffFullJitterBounds(t *testing.T) {
	base, maxDelay := 10*time.Millisecond, time.Second
	for attempt := 0; attempt <= 12; attempt++ {
		ceil := BackoffCeiling(attempt, base, maxDelay)
		want := min(base<<attempt, maxDelay)
		if ceil != want {
			t.Fatalf("attempt %d: ceiling %v, want %v", attempt, ceil, want)
		}
		lo, hi := ceil, time.Duration(0)
		for i := 0; i < 4000; i++ {
			d := Backoff(attempt, base, maxDelay, rand.Int64N)
			if d < 0 || d > ceil {
				t.Fatalf("attempt %d: delay %v outside [0, %v]", attempt, d, ceil)
			}
			lo, hi = min(lo, d), max(hi, d)
		}
		if lo > ceil/10 || hi < ceil*9/10 {
			t.Fatalf("attempt %d: samples [%v, %v] do not span the full-jitter interval [0, %v]", attempt, lo, hi, ceil)
		}
	}
	if c := BackoffCeiling(1<<20, base, maxDelay); c != maxDelay {
		t.Fatalf("huge attempt must saturate at max without overflow, got %v", c)
	}
	if c := BackoffCeiling(5, time.Duration(1<<62), time.Duration(1<<62)); c != time.Duration(1<<62) {
		t.Fatalf("overflow guard failed: %v", c)
	}
	if d := Backoff(3, 0, time.Second, rand.Int64N); d != 0 {
		t.Fatalf("zero base must disable backoff, got %v", d)
	}
	if d := Backoff(-4, base, maxDelay, func(n int64) int64 { return n - 1 }); d != base {
		t.Fatalf("negative attempts clamp to attempt 0 (ceiling = base), got %v", d)
	}
}
