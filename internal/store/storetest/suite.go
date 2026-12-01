// Package storetest is the conformance suite every store.Store implementation must pass. The same tests run
// against store.Memory (always) and store.Postgres (when PULSE_POSTGRES_DSN is set), which is what keeps the two
// implementations strictly equivalent.
package storetest

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/imoudgil/pulse-scheduler/internal/model"
	"github.com/imoudgil/pulse-scheduler/internal/store"
)

// Factory returns a fresh, empty store. It must register its own cleanup.
type Factory func(t *testing.T) store.Store

// Run executes the full conformance suite.
func Run(t *testing.T, newStore Factory) {
	tests := []struct {
		name string
		fn   func(*testing.T, store.Store)
	}{
		{"IdempotencyKeyStorm50Goroutines", testIdempotencyStorm},
		{"IdempotencyKeyConflict", testIdempotencyConflict},
		{"FencingTokenMonotonic", testFencingMonotonic},
		{"FencingTokenConcurrentOnceFencedAlwaysFenced", testFencingConcurrent},
		{"StaleTokenRejectedForEveryMutation", testStaleRejectedEverywhere},
		{"LateAckRejectedAfterLeaseTakeover", testLateAckAfterTakeover},
		{"AckRejectedWhenLeaseExpiredButNotReaped", testAckExpiredUnreaped},
		{"AckIdempotentReplay", testAckIdempotent},
		{"PerWorkerCapacityEnforced", testCapacity},
		{"BacklogBackpressure", testBacklog},
		{"CancelSemantics", testCancel},
		{"RetryResolutionAndDeadLetter", testRetryAndDLQ},
		{"ReleaseLeaseRequeuesImmediately", testRelease},
		{"DelayedAvailability", testDelay},
		{"RenewVersusReapRaceHasSingleWinner", testRenewReapRace},
		{"InvalidTransitionsRejected", testInvalidTransitions},
		{"ConcurrentMixedOperationsKeepInvariants", testConcurrentMixed},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					if f, ok := r.(mustFail); ok {
						t.Fatalf("unexpected error: %v", f.err)
					}
					panic(r)
				}
			}()
			s := newStore(t)
			tc.fn(t, s)
		})
	}
}

const tok model.FencingToken = 1

func ctxT(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// mustFail carries an unexpected error out of must/mustJob; Run converts it into t.Fatalf.
type mustFail struct{ err error }

// must returns v or aborts the current subtest on err (Go cannot spread multi-value calls next to t).
func must[T any](v T, err error) T {
	if err != nil {
		panic(mustFail{err})
	}
	return v
}

func mustJob(j model.Job, _ bool, err error) model.Job { return must(j, err) }

func mustNil(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func wantErr(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("want error %v, got %v", target, err)
	}
}

func spec(key string) model.JobSpec {
	return model.JobSpec{IdempotencyKey: key, Type: "test", Payload: []byte(`{"k":"` + key + `"}`), MaxAttempts: 3}
}

func setup(t *testing.T, s store.Store, workers map[string]int) context.Context {
	t.Helper()
	ctx := ctxT(t)
	must(s.AdvanceFencingToken(ctx, tok))
	for id, c := range workers {
		mustNil(t, s.RegisterWorker(ctx, tok, model.WorkerInfo{ID: id, Capacity: c}))
	}
	return ctx
}

func claimOne(t *testing.T, ctx context.Context, s store.Store, worker string, ttl time.Duration) model.Lease {
	t.Helper()
	ls := must(s.ClaimPendingJobs(ctx, tok, store.ClaimRequest{WorkerID: worker, Limit: 1, LeaseTTL: ttl}))
	if len(ls) != 1 {
		t.Fatalf("want 1 lease for %s, got %d", worker, len(ls))
	}
	return ls[0]
}

func done(l model.Lease, worker string, o model.Outcome) model.Completion {
	return model.Completion{AttemptID: l.AttemptID, JobID: l.JobID, WorkerID: worker, Outcome: o,
		Result: []byte(`{"by":"` + worker + `"}`), Retryable: true, Error: "boom"}
}

func testIdempotencyStorm(t *testing.T, s store.Store) {
	ctx := setup(t, s, nil)
	const n = 50
	var (
		wg      sync.WaitGroup
		start   = make(chan struct{})
		mu      sync.Mutex
		created int
		ids     = map[string]int{}
		errs    []error
	)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			j, c, err := s.CreateJob(ctx, tok, spec("storm-key"), store.CreateOptions{})
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
				return
			}
			ids[j.ID]++
			if c {
				created++
			}
		}()
	}
	close(start)
	wg.Wait()
	if len(errs) > 0 {
		t.Fatalf("storm errors: %v", errs)
	}
	if created != 1 || len(ids) != 1 {
		t.Fatalf("want exactly 1 created job and 1 distinct id, got created=%d ids=%v", created, ids)
	}
	st := must(s.Stats(ctx))
	if st.Total() != 1 {
		t.Fatalf("want 1 job in store, got %d", st.Total())
	}
}

func testIdempotencyConflict(t *testing.T, s store.Store) {
	ctx := setup(t, s, nil)
	j1, c1, err := s.CreateJob(ctx, tok, spec("k"), store.CreateOptions{})
	mustNil(t, err)
	j2, c2, err := s.CreateJob(ctx, tok, spec("k"), store.CreateOptions{})
	mustNil(t, err)
	if !c1 || c2 || j1.ID != j2.ID {
		t.Fatalf("replay must return the original job: c1=%v c2=%v %s %s", c1, c2, j1.ID, j2.ID)
	}
	other := spec("k")
	other.Payload = []byte(`{"different":true}`)
	_, _, err = s.CreateJob(ctx, tok, other, store.CreateOptions{})
	wantErr(t, err, model.ErrDuplicateIdempotencyKey)
	_, _, err = s.CreateJob(ctx, tok, model.JobSpec{Type: "x"}, store.CreateOptions{})
	wantErr(t, err, model.ErrInvalidArgument)
}

func testFencingMonotonic(t *testing.T, s store.Store) {
	ctx := ctxT(t)
	prev := must(s.AdvanceFencingToken(ctx, 5))
	if prev != 0 {
		t.Fatalf("want prev 0, got %d", prev)
	}
	_, _, err := s.CreateJob(ctx, 4, spec("a"), store.CreateOptions{})
	wantErr(t, err, model.ErrStaleFencingToken)
	_, _, err = s.CreateJob(ctx, 5, spec("a"), store.CreateOptions{})
	mustNil(t, err)
	_, err = s.AdvanceFencingToken(ctx, 3)
	wantErr(t, err, model.ErrStaleFencingToken)
	// A write with a newer token registers that token implicitly.
	_, _, err = s.CreateJob(ctx, 7, spec("b"), store.CreateOptions{})
	mustNil(t, err)
	if cur := must(s.CurrentFencingToken(ctx)); cur != 7 {
		t.Fatalf("want current token 7, got %d", cur)
	}
	_, _, err = s.CreateJob(ctx, 5, spec("c"), store.CreateOptions{})
	wantErr(t, err, model.ErrStaleFencingToken)
	if prev := must(s.AdvanceFencingToken(ctx, 7)); prev != 7 {
		t.Fatalf("re-advancing the same token must be idempotent, prev=%d", prev)
	}
	if st := must(s.Stats(ctx)); st.Total() != 2 {
		t.Fatalf("stale writes must not persist; want 2 jobs, got %d", st.Total())
	}
}

func testFencingConcurrent(t *testing.T, s store.Store) {
	ctx := ctxT(t)
	const leaders, writes = 16, 20
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		maxOK    model.FencingToken
		violated []string
	)
	for g := 1; g <= leaders; g++ {
		wg.Add(1)
		go func(token model.FencingToken) {
			defer wg.Done()
			fenced := false
			for i := 0; i < writes; i++ {
				err := s.RegisterWorker(ctx, token, model.WorkerInfo{ID: fmt.Sprintf("w-%d", token), Capacity: 1})
				switch {
				case err == nil && fenced:
					mu.Lock()
					violated = append(violated, fmt.Sprintf("token %d accepted after being fenced", token))
					mu.Unlock()
				case err == nil:
					mu.Lock()
					maxOK = max(maxOK, token)
					mu.Unlock()
				case errors.Is(err, model.ErrStaleFencingToken):
					fenced = true
				default:
					t.Errorf("unexpected error: %v", err)
				}
			}
		}(model.FencingToken(g))
	}
	wg.Wait()
	if len(violated) > 0 {
		t.Fatalf("fencing not monotonic: %v", violated)
	}
	if cur := must(s.CurrentFencingToken(ctx)); cur != maxOK || cur != leaders {
		t.Fatalf("current token %d, max accepted %d, want %d", cur, maxOK, leaders)
	}
}

func testStaleRejectedEverywhere(t *testing.T, s store.Store) {
	ctx := setup(t, s, map[string]int{"w1": 4})
	j := mustJob(s.CreateJob(ctx, tok, spec("job"), store.CreateOptions{}))
	l := claimOne(t, ctx, s, "w1", time.Minute)
	must(s.AdvanceFencingToken(ctx, tok+1))
	const stale = tok
	_, _, err := s.CreateJob(ctx, stale, spec("other"), store.CreateOptions{})
	wantErr(t, err, model.ErrStaleFencingToken)
	_, err = s.CancelJob(ctx, stale, j.ID)
	wantErr(t, err, model.ErrStaleFencingToken)
	wantErr(t, s.RegisterWorker(ctx, stale, model.WorkerInfo{ID: "w2", Capacity: 1}), model.ErrStaleFencingToken)
	_, err = s.ClaimPendingJobs(ctx, stale, store.ClaimRequest{WorkerID: "w1", Limit: 1, LeaseTTL: time.Second})
	wantErr(t, err, model.ErrStaleFencingToken)
	_, err = s.RenewLeases(ctx, stale, store.RenewRequest{WorkerID: "w1", AttemptIDs: []string{l.AttemptID}, LeaseTTL: time.Second})
	wantErr(t, err, model.ErrStaleFencingToken)
	_, err = s.CompleteAttempt(ctx, stale, done(l, "w1", model.OutcomeSucceeded))
	wantErr(t, err, model.ErrStaleFencingToken)
	_, err = s.ReapExpiredLeases(ctx, stale, 10)
	wantErr(t, err, model.ErrStaleFencingToken)
	_, err = s.ResolveRetryable(ctx, stale, []store.Resolution{{JobID: j.ID, ExpectedAttempts: 1}})
	wantErr(t, err, model.ErrStaleFencingToken)
	_, err = s.PruneWorkers(ctx, stale, 0)
	wantErr(t, err, model.ErrStaleFencingToken)
	got := must(s.GetJob(ctx, j.ID))
	if got.Status != model.StatusLeased || got.CurrentAttemptID != l.AttemptID {
		t.Fatalf("stale writes corrupted job: %+v", got)
	}
	// The new leader can still complete the attempt.
	res := must(s.CompleteAttempt(ctx, tok+1, done(l, "w1", model.OutcomeSucceeded)))
	if res.Job.Status != model.StatusSucceeded {
		t.Fatalf("want SUCCEEDED, got %s", res.Job.Status)
	}
}

func testLateAckAfterTakeover(t *testing.T, s store.Store) {
	ctx := setup(t, s, map[string]int{"wA": 1, "wB": 1})
	j := mustJob(s.CreateJob(ctx, tok, spec("late"), store.CreateOptions{}))
	la := claimOne(t, ctx, s, "wA", 150*time.Millisecond)
	time.Sleep(300 * time.Millisecond)
	rr := must(s.RenewLeases(ctx, tok, store.RenewRequest{WorkerID: "wA", AttemptIDs: []string{la.AttemptID}, LeaseTTL: time.Minute}))
	if len(rr.Lost) != 1 || len(rr.Renewed) != 0 {
		t.Fatalf("an expired lease must not be renewable: %+v", rr)
	}
	reaped := must(s.ReapExpiredLeases(ctx, tok, 10))
	if len(reaped) != 1 || reaped[0].Status != model.StatusFailedRetryable {
		t.Fatalf("want 1 reaped FAILED_RETRYABLE job, got %+v", reaped)
	}
	res := must(s.ResolveRetryable(ctx, tok, []store.Resolution{{JobID: j.ID, ExpectedAttempts: 1}}))
	if len(res.Requeued) != 1 {
		t.Fatalf("want requeue, got %+v", res)
	}
	lb := claimOne(t, ctx, s, "wB", time.Minute)
	if lb.AttemptNo != 2 {
		t.Fatalf("want attempt 2, got %d", lb.AttemptNo)
	}
	_, err := s.CompleteAttempt(ctx, tok, done(la, "wA", model.OutcomeSucceeded))
	wantErr(t, err, model.ErrLeaseExpired)
	r := must(s.CompleteAttempt(ctx, tok, done(lb, "wB", model.OutcomeSucceeded)))
	if r.Duplicate || r.Job.Status != model.StatusSucceeded {
		t.Fatalf("lease holder ack must commit: %+v", r)
	}
	// Zombie retries after the takeover committed are still rejected, the holder's replay is a no-op.
	_, err = s.CompleteAttempt(ctx, tok, done(la, "wA", model.OutcomeSucceeded))
	wantErr(t, err, model.ErrLeaseExpired)
	if r := must(s.CompleteAttempt(ctx, tok, done(lb, "wB", model.OutcomeSucceeded))); !r.Duplicate {
		t.Fatalf("replayed ack must be reported as duplicate")
	}
	final := must(s.GetJob(ctx, j.ID))
	if string(final.Result) != `{"by":"wB"}` || final.CurrentAttemptID != lb.AttemptID {
		t.Fatalf("final result must come from the lease holder: %s attempt=%s", final.Result, final.CurrentAttemptID)
	}
	atts := must(s.ListAttempts(ctx, j.ID))
	if len(atts) != 2 || atts[0].Status != model.AttemptExpired || atts[1].Status != model.AttemptSucceeded {
		t.Fatalf("unexpected attempt history: %+v", atts)
	}
}

func testAckExpiredUnreaped(t *testing.T, s store.Store) {
	ctx := setup(t, s, map[string]int{"w": 1})
	mustJob(s.CreateJob(ctx, tok, spec("x"), store.CreateOptions{}))
	l := claimOne(t, ctx, s, "w", 100*time.Millisecond)
	time.Sleep(250 * time.Millisecond)
	_, err := s.CompleteAttempt(ctx, tok, done(l, "w", model.OutcomeSucceeded))
	wantErr(t, err, model.ErrLeaseExpired)
	if j := must(s.GetJob(ctx, l.JobID)); j.Status.IsTerminal() {
		t.Fatalf("expired ack must not commit, job is %s", j.Status)
	}
}

func testAckIdempotent(t *testing.T, s store.Store) {
	ctx := setup(t, s, map[string]int{"w": 2})
	mustJob(s.CreateJob(ctx, tok, spec("i1"), store.CreateOptions{}))
	mustJob(s.CreateJob(ctx, tok, spec("i2"), store.CreateOptions{}))
	ls := must(s.ClaimPendingJobs(ctx, tok, store.ClaimRequest{WorkerID: "w", Limit: 2, LeaseTTL: time.Minute}))
	if len(ls) != 2 {
		t.Fatalf("want 2 leases, got %d", len(ls))
	}
	for i := 0; i < 3; i++ {
		r := must(s.CompleteAttempt(ctx, tok, done(ls[0], "w", model.OutcomeSucceeded)))
		if r.Duplicate != (i > 0) {
			t.Fatalf("ack %d duplicate=%v", i, r.Duplicate)
		}
	}
	f := done(ls[1], "w", model.OutcomeFailed)
	if r := must(s.CompleteAttempt(ctx, tok, f)); r.Job.Status != model.StatusFailedRetryable {
		t.Fatalf("want FAILED_RETRYABLE, got %s", r.Job.Status)
	}
	if r := must(s.CompleteAttempt(ctx, tok, f)); !r.Duplicate {
		t.Fatal("replayed failure must be a duplicate")
	}
	// A different outcome for an already finalised attempt is not a replay.
	_, err := s.CompleteAttempt(ctx, tok, done(ls[1], "w", model.OutcomeSucceeded))
	wantErr(t, err, model.ErrLeaseExpired)
	// Another worker can never complete someone else's attempt.
	_, err = s.CompleteAttempt(ctx, tok, done(ls[0], "intruder", model.OutcomeSucceeded))
	wantErr(t, err, model.ErrLeaseExpired)
}

func testCapacity(t *testing.T, s store.Store) {
	ctx := setup(t, s, map[string]int{"w": 2})
	for i := 0; i < 5; i++ {
		mustJob(s.CreateJob(ctx, tok, spec(fmt.Sprintf("c%d", i)), store.CreateOptions{}))
	}
	req := store.ClaimRequest{WorkerID: "w", Limit: 10, LeaseTTL: time.Minute}
	ls := must(s.ClaimPendingJobs(ctx, tok, req))
	if len(ls) != 2 {
		t.Fatalf("capacity 2 must cap claims, got %d", len(ls))
	}
	if again := must(s.ClaimPendingJobs(ctx, tok, req)); len(again) != 0 {
		t.Fatalf("worker at capacity must get nothing, got %d", len(again))
	}
	must(s.CompleteAttempt(ctx, tok, done(ls[0], "w", model.OutcomeSucceeded)))
	if more := must(s.ClaimPendingJobs(ctx, tok, req)); len(more) != 1 {
		t.Fatalf("one freed slot must allow one claim, got %d", len(more))
	}
	_, err := s.ClaimPendingJobs(ctx, tok, store.ClaimRequest{WorkerID: "ghost", Limit: 1, LeaseTTL: time.Second})
	wantErr(t, err, model.ErrUnknownWorker)
}

func testBacklog(t *testing.T, s store.Store) {
	ctx := setup(t, s, nil)
	opts := store.CreateOptions{MaxBacklog: 3}
	for i := 0; i < 3; i++ {
		mustJob(s.CreateJob(ctx, tok, spec(fmt.Sprintf("b%d", i)), opts))
	}
	_, _, err := s.CreateJob(ctx, tok, spec("b3"), opts)
	wantErr(t, err, model.ErrQueueFull)
	// Idempotent replays of admitted jobs are never rejected by backpressure.
	if _, created, err := s.CreateJob(ctx, tok, spec("b1"), opts); err != nil || created {
		t.Fatalf("replay under backpressure: created=%v err=%v", created, err)
	}
}

func testCancel(t *testing.T, s store.Store) {
	ctx := setup(t, s, map[string]int{"w": 1})
	j1 := mustJob(s.CreateJob(ctx, tok, spec("p"), store.CreateOptions{}))
	c := must(s.CancelJob(ctx, tok, j1.ID))
	if c.Status != model.StatusCancelled || c.FinishedAt.IsZero() {
		t.Fatalf("want CANCELLED with finished_at, got %+v", c)
	}
	_, err := s.CancelJob(ctx, tok, j1.ID)
	wantErr(t, err, model.ErrInvalidTransition)
	_, err = s.CancelJob(ctx, tok, model.NewID())
	wantErr(t, err, model.ErrNotFound)
	if ls := must(s.ClaimPendingJobs(ctx, tok, store.ClaimRequest{WorkerID: "w", Limit: 1, LeaseTTL: time.Minute})); len(ls) != 0 {
		t.Fatal("cancelled job must not be claimable")
	}
	mustJob(s.CreateJob(ctx, tok, spec("running"), store.CreateOptions{}))
	l := claimOne(t, ctx, s, "w", time.Minute)
	must(s.CancelJob(ctx, tok, l.JobID))
	rr := must(s.RenewLeases(ctx, tok, store.RenewRequest{WorkerID: "w", AttemptIDs: []string{l.AttemptID}, LeaseTTL: time.Minute}))
	if len(rr.Lost) != 1 {
		t.Fatalf("cancelled attempt must be reported lost: %+v", rr)
	}
	_, err = s.CompleteAttempt(ctx, tok, done(l, "w", model.OutcomeSucceeded))
	wantErr(t, err, model.ErrLeaseExpired)
	if ls := must(s.ClaimPendingJobs(ctx, tok, store.ClaimRequest{WorkerID: "w", Limit: 1, LeaseTTL: time.Minute})); len(ls) != 0 {
		t.Fatal("capacity must be freed by cancellation and nothing else is pending")
	}
}

func testRetryAndDLQ(t *testing.T, s store.Store) {
	ctx := setup(t, s, map[string]int{"w": 1})
	sp := spec("retry")
	sp.MaxAttempts = 2
	j := mustJob(s.CreateJob(ctx, tok, sp, store.CreateOptions{}))
	l1 := claimOne(t, ctx, s, "w", time.Minute)
	must(s.CompleteAttempt(ctx, tok, done(l1, "w", model.OutcomeFailed)))
	rs := must(s.ListRetryable(ctx, 10))
	if len(rs) != 1 || rs[0].ID != j.ID || rs[0].Attempts != 1 {
		t.Fatalf("want job in retry set with 1 attempt: %+v", rs)
	}
	// A resolution computed from a stale read is skipped.
	if r := must(s.ResolveRetryable(ctx, tok, []store.Resolution{{JobID: j.ID, ExpectedAttempts: 7}})); len(r.Requeued)+len(r.DeadLettered) != 0 {
		t.Fatalf("stale resolution must be skipped: %+v", r)
	}
	must(s.ResolveRetryable(ctx, tok, []store.Resolution{{JobID: j.ID, ExpectedAttempts: 1}}))
	l2 := claimOne(t, ctx, s, "w", time.Minute)
	must(s.CompleteAttempt(ctx, tok, done(l2, "w", model.OutcomeFailed)))
	r := must(s.ResolveRetryable(ctx, tok, []store.Resolution{{JobID: j.ID, ExpectedAttempts: 2, DeadLetter: true, Reason: "exhausted"}}))
	if len(r.DeadLettered) != 1 {
		t.Fatalf("want dead-lettered: %+v", r)
	}
	if got := must(s.GetJob(ctx, j.ID)); got.Status != model.StatusDeadLetter || got.LastError != "exhausted" {
		t.Fatalf("want DEAD_LETTER(exhausted), got %s(%s)", got.Status, got.LastError)
	}
	// Non-retryable failures skip the retry loop entirely.
	mustJob(s.CreateJob(ctx, tok, spec("poison"), store.CreateOptions{}))
	lp := claimOne(t, ctx, s, "w", time.Minute)
	c := done(lp, "w", model.OutcomeFailed)
	c.Retryable = false
	if res := must(s.CompleteAttempt(ctx, tok, c)); res.Job.Status != model.StatusDeadLetter {
		t.Fatalf("permanent failure must dead-letter, got %s", res.Job.Status)
	}
}

func testRelease(t *testing.T, s store.Store) {
	ctx := setup(t, s, map[string]int{"w": 1, "w2": 1})
	mustJob(s.CreateJob(ctx, tok, spec("rel"), store.CreateOptions{}))
	l := claimOne(t, ctx, s, "w", time.Minute)
	res := must(s.CompleteAttempt(ctx, tok, done(l, "w", model.OutcomeReleased)))
	if res.Job.Status != model.StatusPending {
		t.Fatalf("released job must be PENDING, got %s", res.Job.Status)
	}
	l2 := claimOne(t, ctx, s, "w2", time.Minute)
	if l2.JobID != l.JobID || l2.AttemptNo != 2 {
		t.Fatalf("released job must be immediately re-claimable: %+v", l2)
	}
}

func testDelay(t *testing.T, s store.Store) {
	ctx := setup(t, s, map[string]int{"w": 1})
	sp := spec("later")
	sp.Delay = 300 * time.Millisecond
	mustJob(s.CreateJob(ctx, tok, sp, store.CreateOptions{}))
	req := store.ClaimRequest{WorkerID: "w", Limit: 1, LeaseTTL: time.Minute}
	if ls := must(s.ClaimPendingJobs(ctx, tok, req)); len(ls) != 0 {
		t.Fatal("delayed job claimed too early")
	}
	time.Sleep(450 * time.Millisecond)
	if ls := must(s.ClaimPendingJobs(ctx, tok, req)); len(ls) != 1 {
		t.Fatal("delayed job not claimable after its delay")
	}
}

// testRenewReapRace races a lease renewal against the reaper right at the expiry boundary. They must never both
// win: either the lease was renewed (job still leased) or it was reaped (renewal reports it lost).
func testRenewReapRace(t *testing.T, s store.Store) {
	ctx := setup(t, s, map[string]int{"w": 64})
	const rounds = 40
	ttl := 40 * time.Millisecond
	for i := 0; i < rounds; i++ {
		mustJob(s.CreateJob(ctx, tok, spec(fmt.Sprintf("race-%d", i)), store.CreateOptions{}))
		l := claimOne(t, ctx, s, "w", ttl)
		time.Sleep(ttl - time.Duration(i%5)*time.Millisecond + time.Duration(i%3)*time.Millisecond)
		var (
			wg     sync.WaitGroup
			rr     store.RenewResult
			reaped []model.Job
			e1, e2 error
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			rr, e1 = s.RenewLeases(ctx, tok, store.RenewRequest{WorkerID: "w", AttemptIDs: []string{l.AttemptID}, LeaseTTL: time.Minute})
		}()
		go func() { defer wg.Done(); reaped, e2 = s.ReapExpiredLeases(ctx, tok, 100) }()
		wg.Wait()
		mustNil(t, e1)
		mustNil(t, e2)
		renewed, wasReaped := len(rr.Renewed) == 1, len(reaped) == 1
		if renewed && wasReaped {
			t.Fatalf("round %d: lease was both renewed and reaped (split ownership)", i)
		}
		if !renewed && !wasReaped {
			// Legal interleaving: the reaper ran just before expiry, renewal just after. The lease is dead and the
			// next sweep must reclaim it.
			again := must(s.ReapExpiredLeases(ctx, tok, 100))
			if len(again) != 1 {
				t.Fatalf("round %d: unrenewed expired lease was not reaped on the next sweep", i)
			}
			wasReaped = true
		}
		j := must(s.GetJob(ctx, l.JobID))
		if renewed && j.Status != model.StatusRunning {
			t.Fatalf("round %d: renewed lease but job is %s", i, j.Status)
		}
		if wasReaped && j.Status != model.StatusFailedRetryable {
			t.Fatalf("round %d: reaped lease but job is %s", i, j.Status)
		}
		if renewed {
			must(s.CompleteAttempt(ctx, tok, done(l, "w", model.OutcomeSucceeded)))
		}
	}
}

func testInvalidTransitions(t *testing.T, s store.Store) {
	ctx := setup(t, s, map[string]int{"w": 1})
	mustJob(s.CreateJob(ctx, tok, spec("t"), store.CreateOptions{}))
	l := claimOne(t, ctx, s, "w", time.Minute)
	must(s.CompleteAttempt(ctx, tok, done(l, "w", model.OutcomeSucceeded)))
	_, err := s.CancelJob(ctx, tok, l.JobID)
	wantErr(t, err, model.ErrInvalidTransition)
	if r := must(s.ResolveRetryable(ctx, tok, []store.Resolution{{JobID: l.JobID, ExpectedAttempts: 1}})); len(r.Requeued) != 0 {
		t.Fatal("a SUCCEEDED job must never be requeued")
	}
	if j := must(s.GetJob(ctx, l.JobID)); j.Status != model.StatusSucceeded {
		t.Fatalf("terminal job mutated: %s", j.Status)
	}
}

// testConcurrentMixed hammers one store with every mutating operation at once — claims, renewals, all three
// outcomes, abandoned leases left to expire, the reaper, retry resolution and cancellations — then checks the
// global invariants. On PostgreSQL this is the lock-ordering / deadlock regression test: any error other than the
// expected sentinels (e.g. SQLSTATE 40P01 deadlock_detected) fails it.
func testConcurrentMixed(t *testing.T, s store.Store) {
	const workers, capacity, jobs = 6, 3, 150
	wmap := map[string]int{}
	for i := 0; i < workers; i++ {
		wmap[fmt.Sprintf("w%d", i)] = capacity
	}
	ctx := setup(t, s, wmap)
	ids := make([]string, jobs)
	for i := range ids {
		ids[i] = mustJob(s.CreateJob(ctx, tok, spec(fmt.Sprintf("mix-%d", i)), store.CreateOptions{})).ID
	}
	var (
		wg       sync.WaitGroup
		stop     atomic.Bool
		mu       sync.Mutex
		failures []error
	)
	expected := func(err error) bool {
		return err == nil || errors.Is(err, model.ErrLeaseExpired) || errors.Is(err, model.ErrInvalidTransition)
	}
	fail := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		failures = append(failures, err)
	}
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(w), 42))
			id := fmt.Sprintf("w%d", w)
			for !stop.Load() {
				ls, err := s.ClaimPendingJobs(ctx, tok, store.ClaimRequest{WorkerID: id, Limit: 1 + rng.IntN(capacity),
					LeaseTTL: time.Duration(20+rng.IntN(200)) * time.Millisecond})
				if err != nil {
					fail(fmt.Errorf("claim: %w", err))
					return
				}
				for _, l := range ls {
					var err error
					switch r := rng.IntN(10); {
					case r == 0: // abandon: the reaper must reclaim it
						continue
					case r <= 2:
						_, err = s.RenewLeases(ctx, tok, store.RenewRequest{WorkerID: id, AttemptIDs: []string{l.AttemptID}, LeaseTTL: 100 * time.Millisecond})
						if err == nil {
							_, err = s.CompleteAttempt(ctx, tok, done(l, id, model.OutcomeSucceeded))
						}
					case r <= 3:
						_, err = s.CompleteAttempt(ctx, tok, done(l, id, model.OutcomeFailed))
					case r <= 4:
						_, err = s.CompleteAttempt(ctx, tok, done(l, id, model.OutcomeReleased))
					default:
						_, err = s.CompleteAttempt(ctx, tok, done(l, id, model.OutcomeSucceeded))
					}
					if !expected(err) {
						fail(fmt.Errorf("worker %s: %w", id, err))
					}
				}
				time.Sleep(time.Duration(rng.IntN(3)) * time.Millisecond)
			}
		}(w)
	}
	wg.Add(2)
	go func() { // reaper + retry resolver (the dispatcher's sweeper)
		defer wg.Done()
		for !stop.Load() {
			if _, err := s.ReapExpiredLeases(ctx, tok, 50); err != nil {
				fail(fmt.Errorf("reap: %w", err))
				return
			}
			rs, err := s.ListRetryable(ctx, 50)
			if err != nil {
				fail(fmt.Errorf("list retryable: %w", err))
				return
			}
			var res []store.Resolution
			for _, j := range rs {
				res = append(res, store.Resolution{JobID: j.ID, ExpectedAttempts: j.Attempts, DeadLetter: j.Attempts >= j.MaxAttempts})
			}
			if _, err := s.ResolveRetryable(ctx, tok, res); err != nil {
				fail(fmt.Errorf("resolve: %w", err))
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	go func() { // cancellations racing everything else
		defer wg.Done()
		rng := rand.New(rand.NewPCG(7, 7))
		for !stop.Load() {
			if _, err := s.CancelJob(ctx, tok, ids[rng.IntN(len(ids))]); !expected(err) {
				fail(fmt.Errorf("cancel: %w", err))
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
	}()
	time.Sleep(1500 * time.Millisecond)
	stop.Store(true)
	wg.Wait()
	if len(failures) > 0 {
		t.Fatalf("%d unexpected errors under concurrency, first: %v", len(failures), failures[0])
	}
	if st := must(s.Stats(ctx)); st.Total() != jobs {
		t.Fatalf("want %d jobs, got %d", jobs, st.Total())
	}
	active := map[string]int{}
	terminal := 0
	for _, id := range ids {
		j := must(s.GetJob(ctx, id))
		atts := must(s.ListAttempts(ctx, id))
		succ, live := 0, 0
		for _, a := range atts {
			if a.Status == model.AttemptSucceeded {
				succ++
			}
			if !a.Status.IsFinal() {
				live++
				if a.ID != j.CurrentAttemptID || !j.Status.IsLeased() {
					t.Fatalf("job %s (%s): live attempt %s is not its current lease", id, j.Status, a.ID)
				}
			}
		}
		if succ > 1 || (j.Status == model.StatusSucceeded) != (succ == 1) {
			t.Fatalf("job %s: status %s with %d successful attempts", id, j.Status, succ)
		}
		if j.Status.IsLeased() {
			if live != 1 || j.LeaseOwner == "" {
				t.Fatalf("leased job %s has %d live attempts, owner %q", id, live, j.LeaseOwner)
			}
			active[j.LeaseOwner]++
		}
		if j.Status.IsTerminal() {
			terminal++
		}
	}
	for w, n := range active {
		if n > capacity {
			t.Fatalf("worker %s holds %d leases, capacity %d", w, n, capacity)
		}
	}
	if terminal == 0 {
		t.Fatal("no job reached a terminal state; the workload did not exercise the store")
	}
}
