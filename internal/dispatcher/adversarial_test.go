package dispatcher_test

// Adversarial regression tests produced by the self-audit. Each one pins down a hard edge case: goroutine leaks on
// step-down, worker-controlled unbounded responses, orphaned leases on disconnect, the check-then-act window of a
// leader that is deposed mid-request, and leadership flapping under load.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/imoudgil/pulse-scheduler/internal/dispatcher"
	"github.com/imoudgil/pulse-scheduler/internal/election"
	"github.com/imoudgil/pulse-scheduler/internal/model"
	"github.com/imoudgil/pulse-scheduler/internal/store"
	"github.com/imoudgil/pulse-scheduler/pkg/api"
)

// Audit #1 — step-down must release every in-flight long-poll promptly and leave no goroutine behind.
func TestAuditStepDownReleasesLongPollsWithoutLeaks(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	st, ec := store.NewMemory(), election.NewMemoryCluster()
	n := startNode(st, ec, "A", dispatcher.Config{LeaseTTL: time.Minute, MaxPollWait: 30 * time.Second})
	defer n.stop()
	waitFor(t, 5*time.Second, "A leads", n.d.IsLeader)
	ctx := context.Background()
	for i := 0; i < 20; i++ {
		if _, err := n.d.RegisterWorker(ctx, &api.RegisterWorkerRequest{WorkerID: fmt.Sprintf("w%d", i), Capacity: 1}); err != nil {
			t.Fatal(err)
		}
	}
	errs := make(chan error, 20)
	for i := 0; i < 20; i++ {
		go func(i int) {
			_, err := n.d.PollAssignments(ctx, &api.PollAssignmentsRequest{WorkerID: fmt.Sprintf("w%d", i), MaxAssignments: 1, WaitMs: 30_000})
			errs <- err
		}(i)
	}
	time.Sleep(100 * time.Millisecond) // all 20 are parked in the long-poll
	start := time.Now()
	if !ec.ForceExpire("A") {
		t.Fatal("ForceExpire failed")
	}
	for i := 0; i < 20; i++ {
		select {
		case err := <-errs:
			if !errors.Is(err, model.ErrNotLeader) {
				t.Fatalf("parked poll must fail over with NOT_LEADER on step-down, got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("long-poll %d still parked %v after step-down", i, time.Since(start))
		}
	}
}

// Audit #2 — a worker can register any capacity and ask for any number of assignments; one poll must still be
// bounded by MaxAssignmentsPerPoll so a single response cannot drain the whole backlog.
func TestAuditPollResponseBoundedDespiteWorkerControlledLimits(t *testing.T) {
	st, ec := store.NewMemory(), election.NewMemoryCluster()
	n := startNode(st, ec, "A", dispatcher.Config{LeaseTTL: time.Minute, MaxAssignmentsPerPoll: 50, MaxBacklog: -1})
	defer n.stop()
	waitFor(t, 5*time.Second, "A leads", n.d.IsLeader)
	ctx := context.Background()
	for i := 0; i < 400; i++ {
		if _, err := n.d.SubmitJob(ctx, &api.SubmitJobRequest{IdempotencyKey: fmt.Sprintf("k%d", i), Type: "t"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := n.d.RegisterWorker(ctx, &api.RegisterWorkerRequest{WorkerID: "greedy", Capacity: 1 << 30}); err != nil {
		t.Fatal(err)
	}
	resp, err := n.d.PollAssignments(ctx, &api.PollAssignmentsRequest{WorkerID: "greedy", MaxAssignments: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Assignments) != 50 {
		t.Fatalf("one poll returned %d leases, want the server cap of 50", len(resp.Assignments))
	}
}

// cancelOnClaim cancels the poller's context right after the claim commits (a client disconnect racing the claim).
type cancelOnClaim struct {
	*store.Memory
	cancel context.CancelFunc
	armed  atomic.Bool
}

func (c *cancelOnClaim) ClaimPendingJobs(ctx context.Context, tok model.FencingToken, r store.ClaimRequest) ([]model.Lease, error) {
	ls, err := c.Memory.ClaimPendingJobs(ctx, tok, r)
	if len(ls) > 0 && c.armed.CompareAndSwap(true, false) {
		c.cancel()
	}
	return ls, err
}

// Audit #3 — leases claimed for a poller that disconnected mid-claim must be released immediately, not orphaned
// until lease expiry (with a long TTL that would stall the jobs for the whole TTL).
func TestAuditOrphanedLeasesReleasedWhenPollerDisconnects(t *testing.T) {
	mem := store.NewMemory()
	reqCtx, cancelReq := context.WithCancel(context.Background())
	st := &cancelOnClaim{Memory: mem, cancel: cancelReq}
	ec := election.NewMemoryCluster()
	n := startNode(st, ec, "A", dispatcher.Config{LeaseTTL: time.Hour})
	defer n.stop()
	waitFor(t, 5*time.Second, "A leads", n.d.IsLeader)
	ctx := context.Background()
	if _, err := n.d.RegisterWorker(ctx, &api.RegisterWorkerRequest{WorkerID: "w", Capacity: 5}); err != nil {
		t.Fatal(err)
	}
	var ids []string
	for i := 0; i < 3; i++ {
		r, err := n.d.SubmitJob(ctx, &api.SubmitJobRequest{IdempotencyKey: fmt.Sprintf("o%d", i), Type: "t"})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, r.Job.ID)
	}
	st.armed.Store(true)
	if _, err := n.d.PollAssignments(reqCtx, &api.PollAssignmentsRequest{WorkerID: "w", MaxAssignments: 5}); !errors.Is(err, context.Canceled) {
		t.Fatalf("disconnected poller must get its cancellation back, got %v", err)
	}
	for _, id := range ids {
		j, _ := mem.GetJob(ctx, id)
		atts, _ := mem.ListAttempts(ctx, id)
		if j.Status != model.StatusPending || len(atts) != 1 || atts[0].Status != model.AttemptReleased {
			t.Fatalf("job %s must be PENDING with one RELEASED attempt, got %s %+v", id, j.Status, atts)
		}
	}
	resp, err := n.d.PollAssignments(ctx, &api.PollAssignmentsRequest{WorkerID: "w", MaxAssignments: 5})
	if err != nil || len(resp.Assignments) != 3 {
		t.Fatalf("released jobs must be immediately re-dispatchable: %d %v", len(resp.Assignments), err)
	}
}

// gateCompletes parks CompleteAttempt calls carrying a given token until released: it widens the window between
// "this node checked it is leader" and "its write reaches the store" as far as a GC pause or slow network would.
type gateCompletes struct {
	*store.Memory
	token   atomic.Int64
	entered chan struct{}
	release chan struct{}
}

func (g *gateCompletes) CompleteAttempt(ctx context.Context, tok model.FencingToken, c model.Completion) (store.CompleteResult, error) {
	if int64(tok) == g.token.Load() {
		g.entered <- struct{}{}
		<-g.release
	}
	return g.Memory.CompleteAttempt(ctx, tok, c)
}

// Audit #4 — check-then-act: a request that passed the leadership check under T1 but whose write lands after B
// fenced with T2 must be rejected by the store. Leadership checks alone can never be trusted; only fencing can.
func TestAuditInflightWriteFromDeposedLeaderIsFenced(t *testing.T) {
	mem := store.NewMemory()
	st := &gateCompletes{Memory: mem, entered: make(chan struct{}), release: make(chan struct{})}
	ec := election.NewMemoryCluster()
	cfg := dispatcher.Config{LeaseTTL: time.Minute, SweepInterval: time.Hour}
	a := startNode(st, ec, "A", cfg)
	defer a.stop()
	waitFor(t, 5*time.Second, "A leads", a.d.IsLeader)
	b := startNode(st, ec, "B", cfg)
	defer b.stop()
	ctx := context.Background()
	if _, err := a.d.RegisterWorker(ctx, &api.RegisterWorkerRequest{WorkerID: "w", Capacity: 1}); err != nil {
		t.Fatal(err)
	}
	sub, err := a.d.SubmitJob(ctx, &api.SubmitJobRequest{IdempotencyKey: "inflight", Type: "t"})
	if err != nil {
		t.Fatal(err)
	}
	p, err := a.d.PollAssignments(ctx, &api.PollAssignmentsRequest{WorkerID: "w", MaxAssignments: 1})
	if err != nil || len(p.Assignments) != 1 {
		t.Fatalf("poll: %v", err)
	}
	l := p.Assignments[0]
	st.token.Store(int64(a.d.Status().Token))
	ack := &api.AckResultRequest{WorkerID: "w", AttemptID: l.AttemptID, JobID: l.JobID, Outcome: api.OutcomeSucceeded, Result: []byte(`"zombie"`)}
	res := make(chan error, 1)
	go func() {
		_, err := a.d.AckResult(ctx, ack)
		res <- err
	}()
	<-st.entered // A validated its leadership and is now "paused" before writing
	ec.Partition("A")
	waitFor(t, 5*time.Second, "B fenced in", b.d.IsLeader)
	close(st.release)
	if err := <-res; !errors.Is(err, model.ErrStaleFencingToken) {
		t.Fatalf("delayed write from deposed leader must be fenced, got %v", err)
	}
	if j, _ := mem.GetJob(ctx, sub.Job.ID); j.Status != model.StatusLeased {
		t.Fatalf("fenced write must not change the job, got %s", j.Status)
	}
	// The worker retries against the real leader with its still-valid lease: committed exactly once.
	ack.Result = []byte(`"real"`)
	r, err := b.d.AckResult(ctx, ack)
	if err != nil || r.JobStatus != api.JobStatusSucceeded {
		t.Fatalf("ack via B: %+v %v", r, err)
	}
	if j, _ := mem.GetJob(ctx, sub.Job.ID); string(j.Result) != `"real"` || mem.TerminalCommits()[j.ID] != 1 {
		t.Fatalf("result %s commits %d", j.Result, mem.TerminalCommits()[j.ID])
	}
	ec.Heal("A")
}

// Audit #5 — rapid leadership flapping under concurrent load: tokens strictly increase, every term's background
// goroutines exit (goleak), and no job is ever committed twice.
func TestAuditLeadershipFlappingUnderLoad(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	st, ec := store.NewMemory(), election.NewMemoryCluster()
	var (
		mu     sync.Mutex
		tokens []model.FencingToken
	)
	cfg := dispatcher.Config{
		LeaseTTL: 300 * time.Millisecond, SweepInterval: 10 * time.Millisecond, RetryBaseBackoff: time.Millisecond,
		RetryMaxBackoff: 5 * time.Millisecond, MaxPollWait: 50 * time.Millisecond,
		OnLeadershipChange: func(ev dispatcher.LeadershipEvent) {
			if ev.Leader {
				mu.Lock()
				tokens = append(tokens, ev.Token)
				mu.Unlock()
			}
		},
	}
	nodes := []*node{startNode(st, ec, "A", cfg), startNode(st, ec, "B", cfg), startNode(st, ec, "C", cfg)}
	leader := func() *node {
		for _, n := range nodes {
			if n.d.IsLeader() {
				return n
			}
		}
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var submitted, completed atomic.Int64
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			id := fmt.Sprintf("w%d", w)
			for i := 0; ctx.Err() == nil; i++ {
				n := leader()
				if n == nil {
					time.Sleep(time.Millisecond)
					continue
				}
				if _, err := n.d.SubmitJob(ctx, &api.SubmitJobRequest{IdempotencyKey: fmt.Sprintf("%s-%d", id, i), Type: "t"}); err == nil {
					submitted.Add(1)
				}
				_, _ = n.d.RegisterWorker(ctx, &api.RegisterWorkerRequest{WorkerID: id, Capacity: 4})
				p, err := n.d.PollAssignments(ctx, &api.PollAssignmentsRequest{WorkerID: id, MaxAssignments: 4, WaitMs: 20})
				if err != nil {
					continue
				}
				for _, a := range p.Assignments {
					if n2 := leader(); n2 != nil {
						if r, err := n2.d.AckResult(ctx, &api.AckResultRequest{WorkerID: id, AttemptID: a.AttemptID, JobID: a.JobID, Outcome: api.OutcomeSucceeded}); err == nil && !r.Duplicate {
							completed.Add(1)
						}
					}
				}
			}
		}(w)
	}
	for flap := 0; flap < 15; flap++ {
		waitFor(t, 5*time.Second, "a leader", func() bool { return leader() != nil })
		time.Sleep(20 * time.Millisecond)
		if l := leader(); l != nil {
			ec.ForceExpire(l.d.Status().NodeID)
		}
	}
	cancel()
	wg.Wait()
	for _, n := range nodes {
		n.stop()
	}
	mu.Lock()
	defer mu.Unlock()
	if len(tokens) < 15 {
		t.Fatalf("expected at least 15 terms, got %d", len(tokens))
	}
	for i := 1; i < len(tokens); i++ {
		if tokens[i] <= tokens[i-1] {
			t.Fatalf("fencing tokens not strictly increasing: %v", tokens)
		}
	}
	for id, c := range st.TerminalCommits() {
		if c != 1 {
			t.Fatalf("job %s committed %d times", id, c)
		}
	}
	if completed.Load() == 0 || submitted.Load() == 0 {
		t.Fatalf("no progress under flapping: submitted=%d completed=%d", submitted.Load(), completed.Load())
	}
	t.Logf("%d terms, %d jobs submitted, %d committed exactly once", len(tokens), submitted.Load(), completed.Load())
}

// countingFence counts fencing attempts.
type countingFence struct {
	*store.Memory
	calls atomic.Int64
}

func (c *countingFence) AdvanceFencingToken(ctx context.Context, tok model.FencingToken) (model.FencingToken, error) {
	c.calls.Add(1)
	return c.Memory.AdvanceFencingToken(ctx, tok)
}

// Audit #6 — an elector whose tokens lag the store (in-memory election restarted against a persistent store) can
// win every campaign yet never fence. That must back off instead of hot-looping, and seeding the election from
// the store's current token must restore progress.
func TestAuditUnfenceableTermBacksOffAndSeedingRecovers(t *testing.T) {
	mem := store.NewMemory()
	if _, err := mem.AdvanceFencingToken(context.Background(), 100); err != nil {
		t.Fatal(err)
	}
	st := &countingFence{Memory: mem}
	ec := election.NewMemoryCluster() // issues tokens 1, 2, 3, … < 100
	n := startNode(st, ec, "A", dispatcher.Config{CampaignRetry: 100 * time.Millisecond})
	time.Sleep(500 * time.Millisecond)
	calls := st.calls.Load()
	n.stop()
	if n.d.IsLeader() {
		t.Fatal("a node with a stale token must never act as leader")
	}
	if calls < 2 || calls > 8 {
		t.Fatalf("fencing attempted %d times in 500ms; want a bounded retry cadence (~5), not a hot loop", calls)
	}
	ec2 := election.NewMemoryCluster()
	cur, _ := mem.CurrentFencingToken(context.Background())
	ec2.SeedToken(cur)
	n2 := startNode(st, ec2, "A", dispatcher.Config{})
	defer n2.stop()
	waitFor(t, 5*time.Second, "seeded node leads", n2.d.IsLeader)
	if tok := n2.d.Status().Token; tok <= 100 {
		t.Fatalf("seeded token %d must exceed the persisted 100", tok)
	}
}
