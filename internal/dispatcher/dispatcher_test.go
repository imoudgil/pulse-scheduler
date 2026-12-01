package dispatcher_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/imoudgil/pulse-scheduler/internal/cluster"
	"github.com/imoudgil/pulse-scheduler/internal/dispatcher"
	"github.com/imoudgil/pulse-scheduler/internal/election"
	"github.com/imoudgil/pulse-scheduler/internal/model"
	"github.com/imoudgil/pulse-scheduler/internal/store"
	"github.com/imoudgil/pulse-scheduler/internal/telemetry"
	"github.com/imoudgil/pulse-scheduler/internal/worker"
	"github.com/imoudgil/pulse-scheduler/pkg/api"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func waitFor(t *testing.T, timeout time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for: %s", timeout, msg)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// node is an in-process dispatcher (no HTTP) used for deterministic fencing tests.
type node struct {
	d      *dispatcher.Dispatcher
	el     *election.MemoryElector
	cancel context.CancelFunc
	done   chan struct{}
}

func startNode(st store.Store, c *election.MemoryCluster, id string, cfg dispatcher.Config) *node {
	cfg.NodeID = id
	el := c.NewElector(id, "http://"+id, 200*time.Millisecond)
	d := dispatcher.New(cfg, st, el)
	ctx, cancel := context.WithCancel(context.Background())
	n := &node{d: d, el: el, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(n.done)
		_ = d.Run(ctx)
	}()
	return n
}

func (n *node) stop() {
	n.cancel()
	<-n.done
	_ = n.el.Close()
}

// TestSplitBrainZombieLeaderIsFenced partitions leader A from the election so it keeps believing it leads (a
// zombie holding token T1), waits for B to win with T2 > T1, then has A attempt every kind of control-plane write.
// Each one must be rejected with ErrStaleFencingToken, A must step down, and the store must be bit-for-bit
// unchanged by the zombie.
func TestSplitBrainZombieLeaderIsFenced(t *testing.T) {
	ops := map[string]func(ctx context.Context, a *dispatcher.Dispatcher, leased api.Assignment) error{
		"dispatch": func(ctx context.Context, a *dispatcher.Dispatcher, _ api.Assignment) error {
			_, err := a.PollAssignments(ctx, &api.PollAssignmentsRequest{WorkerID: "w", MaxAssignments: 5})
			return err
		},
		"reap-and-requeue": func(ctx context.Context, a *dispatcher.Dispatcher, _ api.Assignment) error {
			return a.SweepOnce(ctx)
		},
		"ack": func(ctx context.Context, a *dispatcher.Dispatcher, l api.Assignment) error {
			_, err := a.AckResult(ctx, &api.AckResultRequest{WorkerID: "w", AttemptID: l.AttemptID, JobID: l.JobID, Outcome: api.OutcomeSucceeded})
			return err
		},
		"renew": func(ctx context.Context, a *dispatcher.Dispatcher, l api.Assignment) error {
			_, err := a.Heartbeat(ctx, &api.HeartbeatRequest{WorkerID: "w", ActiveAttemptIDs: []string{l.AttemptID}})
			return err
		},
		"submit": func(ctx context.Context, a *dispatcher.Dispatcher, _ api.Assignment) error {
			_, err := a.SubmitJob(ctx, &api.SubmitJobRequest{IdempotencyKey: "zombie-job", Type: "t"})
			return err
		},
		"cancel": func(ctx context.Context, a *dispatcher.Dispatcher, l api.Assignment) error {
			_, err := a.CancelJob(ctx, &api.CancelJobRequest{JobID: l.JobID})
			return err
		},
	}
	for name, op := range ops {
		t.Run(name, func(t *testing.T) {
			ctx, cancelCtx := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancelCtx()
			st := store.NewMemory()
			ec := election.NewMemoryCluster()
			cfg := dispatcher.Config{LeaseTTL: time.Minute, SweepInterval: time.Hour}
			a := startNode(st, ec, "A", cfg)
			defer a.stop()
			waitFor(t, 5*time.Second, "A leads", a.d.IsLeader)
			b := startNode(st, ec, "B", cfg)
			defer b.stop()

			if _, err := a.d.RegisterWorker(ctx, &api.RegisterWorkerRequest{WorkerID: "w", Capacity: 10}); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 20; i++ {
				if _, err := a.d.SubmitJob(ctx, &api.SubmitJobRequest{IdempotencyKey: fmt.Sprintf("job-%d", i), Type: "t"}); err != nil {
					t.Fatal(err)
				}
			}
			poll, err := a.d.PollAssignments(ctx, &api.PollAssignmentsRequest{WorkerID: "w", MaxAssignments: 1})
			if err != nil || len(poll.Assignments) != 1 {
				t.Fatalf("lease one job under A: %v %v", poll, err)
			}
			t1 := a.d.Status().Token

			ec.Partition("A")
			waitFor(t, 5*time.Second, "B elected after A's lease expired", b.d.IsLeader)
			t2 := b.d.Status().Token
			if t2 <= t1 {
				t.Fatalf("T2=%d must exceed T1=%d", t2, t1)
			}
			if !a.d.IsLeader() {
				t.Fatal("partitioned A must still believe it leads (zombie)")
			}
			before := st.Snapshot()

			err = op(ctx, a.d, poll.Assignments[0])
			if !errors.Is(err, model.ErrStaleFencingToken) {
				t.Fatalf("zombie %s must fail with ErrStaleFencingToken, got %v", name, err)
			}
			if !errors.Is(err, model.ErrNotLeader) || api.CodeOf(err) != api.CodeStaleFencingToken {
				t.Fatalf("zombie error must surface as a failover-class error, got %v (code %s)", err, api.CodeOf(err))
			}
			waitFor(t, time.Second, "zombie steps down", func() bool { return !a.d.IsLeader() })
			if got := telemetry.CounterValue(a.d.Metrics().StaleFencingRejections); got < 1 {
				t.Fatalf("stale rejection metric = %v", got)
			}
			// Store-level: every write with T1 is rejected, including a reap of the (genuinely leased) job.
			if _, err := st.ReapExpiredLeases(ctx, t1, 100); !errors.Is(err, model.ErrStaleFencingToken) {
				t.Fatalf("reap with T1: %v", err)
			}
			if _, err := st.ClaimPendingJobs(ctx, t1, store.ClaimRequest{WorkerID: "w", Limit: 5, LeaseTTL: time.Second}); !errors.Is(err, model.ErrStaleFencingToken) {
				t.Fatalf("claim with T1: %v", err)
			}
			if after := st.Snapshot(); !reflect.DeepEqual(before, after) {
				t.Fatal("zombie leader corrupted the store")
			}
			// The real leader is unaffected and keeps dispatching.
			got, err := b.d.PollAssignments(ctx, &api.PollAssignmentsRequest{WorkerID: "w", MaxAssignments: 3})
			if err != nil || len(got.Assignments) != 3 || got.Assignments[0].FencingToken != int64(t2) {
				t.Fatalf("B dispatch after split-brain: %+v %v", got, err)
			}
			ec.Heal("A")
			time.Sleep(100 * time.Millisecond)
			if a.d.IsLeader() || !b.d.IsLeader() {
				t.Fatal("after healing, A must be standby and B the leader")
			}
		})
	}
}

type commitAuditor interface {
	TerminalCommits() map[string]int
}

func assertExactlyOnce(t *testing.T, ctx context.Context, st *store.Memory, ledger *worker.Ledger, jobIDs []string, want model.JobStatus) {
	t.Helper()
	commits := st.TerminalCommits()
	for _, id := range jobIDs {
		j, err := st.GetJob(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if j.Status != want {
			t.Fatalf("job %s: status %s, want %s (last error %q)", id, j.Status, want, j.LastError)
		}
		if commits[id] != 1 {
			t.Fatalf("job %s committed %d times", id, commits[id])
		}
		atts, _ := st.ListAttempts(ctx, id)
		succ := 0
		for _, a := range atts {
			if a.Status == model.AttemptSucceeded {
				succ++
			}
		}
		if want == model.StatusSucceeded {
			if succ != 1 {
				t.Fatalf("job %s has %d SUCCEEDED attempts", id, succ)
			}
			var r worker.SimResult
			if err := json.Unmarshal(j.Result, &r); err != nil || r.AttemptID != j.CurrentAttemptID {
				t.Fatalf("job %s: committed result %s does not belong to committing attempt %s", id, j.Result, j.CurrentAttemptID)
			}
			if ledger != nil {
				found := false
				for _, e := range ledger.Executions(id) {
					found = found || (e.AttemptID == j.CurrentAttemptID && string(e.Result) == string(j.Result))
				}
				if !found {
					t.Fatalf("job %s: committed result was never produced by an execution", id)
				}
			}
		}
	}
	var _ commitAuditor = st
}

func simPayload(sleepMs int) []byte {
	b, _ := json.Marshal(worker.SimPayload{Kind: "fast", SleepMs: sleepMs})
	return b
}

type leaderLog struct {
	mu     sync.Mutex
	events []dispatcher.LeadershipEvent
}

func (l *leaderLog) record(ev dispatcher.LeadershipEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, ev)
}

func (l *leaderLog) electedAfter(t time.Time) (dispatcher.LeadershipEvent, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, ev := range l.events {
		if ev.Leader && ev.At.After(t) {
			return ev, true
		}
	}
	return dispatcher.LeadershipEvent{}, false
}

func fastCfg() dispatcher.Config {
	return dispatcher.Config{
		LeaseTTL: 600 * time.Millisecond, HeartbeatInterval: 120 * time.Millisecond, SweepInterval: 25 * time.Millisecond,
		RetryBaseBackoff: 5 * time.Millisecond, RetryMaxBackoff: 100 * time.Millisecond, MaxPollWait: 500 * time.Millisecond,
	}
}

// TestLeaderCrashMidDispatch hard-kills the active leader while 300 jobs are being submitted and executed by 3
// workers. The standby must take over and every job must be committed exactly once.
func TestLeaderCrashMidDispatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	ledger := worker.NewLedger()
	var ll leaderLog
	c, err := cluster.New(cluster.Config{
		Schedulers: 2, Workers: 3, WorkerConcurrency: 8, ElectionTTL: 200 * time.Millisecond,
		Dispatcher: fastCfg(), WorkerPollWait: 200 * time.Millisecond,
		NewExecutor:        func(string) worker.Executor { return worker.SimExecutor{Ledger: ledger} },
		OnLeadershipChange: ll.record,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	old, err := c.WaitForLeader(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	oldToken := old.Dispatcher().Status().Token
	cl := c.NewClient("submitter")

	const total = 300
	ids := make([]string, total)
	var (
		wg        sync.WaitGroup
		submitted atomic.Int64
		killedAt  time.Time
		killOnce  sync.Once
	)
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := g; i < total; i += 6 {
				resp, err := cl.SubmitJob(ctx, &api.SubmitJobRequest{
					IdempotencyKey: fmt.Sprintf("crash-%d", i), Type: "sim", Payload: simPayload(5 + i%20), MaxAttempts: 10,
				})
				if err != nil {
					t.Errorf("submit %d: %v", i, err)
					return
				}
				ids[i] = resp.Job.ID
				if submitted.Add(1) == total/2 {
					killOnce.Do(func() {
						killedAt = time.Now()
						c.KillNode(old) // mid-flight: half submitted, many leased and running
					})
				}
			}
		}(g)
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	newLeader, err := c.WaitForLeader(ctx, old)
	if err != nil {
		t.Fatal(err)
	}
	ev, ok := ll.electedAfter(killedAt)
	if !ok || ev.Token <= oldToken || ev.NodeID != newLeader.ID {
		t.Fatalf("standby must take over with a larger token: %+v (old token %d)", ev, oldToken)
	}
	t.Logf("leader %s crashed; %s took over with token %d after %v", old.ID, ev.NodeID, ev.Token, ev.At.Sub(killedAt))

	waitFor(t, 45*time.Second, "all 300 jobs SUCCEEDED", func() bool {
		s, _ := c.Store.Stats(ctx)
		return s.ByStatus[model.StatusSucceeded] == total
	})
	if s, _ := c.Store.Stats(ctx); s.Total() != total {
		t.Fatalf("want exactly %d jobs (idempotent submits across failover), got %d", total, s.Total())
	}
	assertExactlyOnce(t, ctx, c.Store, ledger, ids, model.StatusSucceeded)
	if got := telemetry.CounterValue(newLeader.Metrics.LeaderFailovers); got < 1 {
		t.Fatalf("failover metric on new leader = %v", got)
	}
}

// blockingExecutor never finishes on its own: it models a frozen or crashed worker holding leases.
type blockingExecutor struct{ started *atomic.Int64 }

func (b blockingExecutor) Execute(ctx context.Context, _ worker.Task) ([]byte, error) {
	b.started.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestWorkerCrashLeaseExpiryReclaimsJobs crashes a worker that holds leases without acking; the sweeper must
// reclaim the expired leases and surviving workers must finish every job exactly once.
func TestWorkerCrashLeaseExpiryReclaimsJobs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ledger := worker.NewLedger()
	var started atomic.Int64
	cfg := fastCfg()
	cfg.LeaseTTL = 300 * time.Millisecond
	c, err := cluster.New(cluster.Config{
		Schedulers: 2, Workers: 0, WorkerConcurrency: 5, Dispatcher: cfg, WorkerPollWait: 100 * time.Millisecond,
		NewExecutor: func(id string) worker.Executor {
			if id == "victim" {
				return blockingExecutor{started: &started}
			}
			return worker.SimExecutor{Ledger: ledger}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.WaitForLeader(ctx, nil); err != nil {
		t.Fatal(err)
	}
	cl := c.NewClient("submitter")
	ids := make([]string, 20)
	for i := range ids {
		r, err := cl.SubmitJob(ctx, &api.SubmitJobRequest{IdempotencyKey: fmt.Sprintf("wc-%d", i), Type: "sim", Payload: simPayload(2), MaxAttempts: 5})
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = r.Job.ID
	}
	victim, err := c.StartWorker("victim")
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "victim holds 5 leases", func() bool { return len(victim.Worker.ActiveAttempts()) == 5 && started.Load() == 5 })
	held := victim.Worker.ActiveAttempts()
	c.KillWorker("victim")
	for i := 0; i < 2; i++ {
		if _, err := c.StartWorker(fmt.Sprintf("survivor-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 20*time.Second, "all jobs SUCCEEDED", func() bool {
		s, _ := c.Store.Stats(ctx)
		return s.ByStatus[model.StatusSucceeded] == len(ids)
	})
	assertExactlyOnce(t, ctx, c.Store, ledger, ids, model.StatusSucceeded)
	expired := 0
	for _, id := range ids {
		atts, _ := c.Store.ListAttempts(ctx, id)
		for _, a := range atts {
			if a.WorkerID == "victim" {
				if a.Status != model.AttemptExpired {
					t.Fatalf("victim attempt %s ended as %s, want EXPIRED", a.ID, a.Status)
				}
				expired++
			}
		}
	}
	if expired != len(held) {
		t.Fatalf("want %d expired victim attempts, got %d", len(held), expired)
	}
	reaped := 0.0
	for _, n := range c.Nodes() {
		reaped += telemetry.CounterValue(n.Metrics.LeasesReaped)
	}
	if reaped < float64(len(held)) {
		t.Fatalf("reaped metric %v < %d", reaped, len(held))
	}
}

// TestLateCompletingZombieWorkerAckRejected drives the RPCs over real HTTP: worker A's lease expires, the job is
// reclaimed, worker B completes it, then A's late ack arrives and must be rejected without touching the result.
func TestLateCompletingZombieWorkerAckRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cfg := fastCfg()
	cfg.LeaseTTL = 200 * time.Millisecond
	c, err := cluster.New(cluster.Config{Schedulers: 1, Dispatcher: cfg})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.WaitForLeader(ctx, nil); err != nil {
		t.Fatal(err)
	}
	cl := c.NewClient("driver")
	for _, w := range []string{"wA", "wB"} {
		if _, err := cl.RegisterWorker(ctx, &api.RegisterWorkerRequest{WorkerID: w, Capacity: 1}); err != nil {
			t.Fatal(err)
		}
	}
	sub, err := cl.SubmitJob(ctx, &api.SubmitJobRequest{IdempotencyKey: "zombie-worker", Type: "sim"})
	if err != nil {
		t.Fatal(err)
	}
	pa, err := cl.PollAssignments(ctx, &api.PollAssignmentsRequest{WorkerID: "wA", MaxAssignments: 1, WaitMs: 500})
	if err != nil || len(pa.Assignments) != 1 {
		t.Fatalf("wA poll: %+v %v", pa, err)
	}
	a1 := pa.Assignments[0]
	// wA freezes (no heartbeats). wB long-polls until the sweeper reclaims and re-queues the job.
	pb, err := cl.PollAssignments(ctx, &api.PollAssignmentsRequest{WorkerID: "wB", MaxAssignments: 1, WaitMs: 3000})
	if err != nil || len(pb.Assignments) != 1 || pb.Assignments[0].JobID != a1.JobID {
		t.Fatalf("wB must receive the reclaimed job: %+v %v", pb, err)
	}
	a2 := pb.Assignments[0]
	if a2.AttemptNo != 2 || a2.AttemptID == a1.AttemptID {
		t.Fatalf("want a fresh second attempt, got %+v", a2)
	}
	rb, err := cl.AckResult(ctx, &api.AckResultRequest{WorkerID: "wB", AttemptID: a2.AttemptID, JobID: a2.JobID, Outcome: api.OutcomeSucceeded, Result: []byte(`"B"`)})
	if err != nil || rb.JobStatus != api.JobStatusSucceeded || rb.Duplicate {
		t.Fatalf("wB ack: %+v %v", rb, err)
	}
	// The zombie wakes up and acks — both success and failure outcomes must bounce off.
	for _, o := range []api.AttemptOutcome{api.OutcomeSucceeded, api.OutcomeFailed} {
		_, err = cl.AckResult(ctx, &api.AckResultRequest{WorkerID: "wA", AttemptID: a1.AttemptID, JobID: a1.JobID, Outcome: o, Result: []byte(`"A"`), Retryable: true})
		if !errors.Is(err, model.ErrLeaseExpired) || api.CodeOf(err) != api.CodeLeaseExpired {
			t.Fatalf("late %s ack from zombie must be LEASE_EXPIRED, got %v", o, err)
		}
	}
	hb, err := cl.Heartbeat(ctx, &api.HeartbeatRequest{WorkerID: "wA", ActiveAttemptIDs: []string{a1.AttemptID}})
	if err != nil || len(hb.LostAttemptIDs) != 1 {
		t.Fatalf("zombie heartbeat must report its lease lost: %+v %v", hb, err)
	}
	got, err := cl.GetJob(ctx, &api.GetJobRequest{JobID: sub.Job.ID})
	if err != nil || got.Job.Status != api.JobStatusSucceeded || string(got.Job.Result) != `"B"` || got.Job.CurrentAttemptID != a2.AttemptID {
		t.Fatalf("final job corrupted: %+v %v", got.Job, err)
	}
	if n := c.Store.TerminalCommits()[sub.Job.ID]; n != 1 {
		t.Fatalf("job committed %d times", n)
	}
}

// TestBackpressureAndCapacity checks admission control (QUEUE_FULL) and per-worker in-flight capacity.
func TestBackpressureAndCapacity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cfg := fastCfg()
	cfg.MaxBacklog = 5
	c, err := cluster.New(cluster.Config{Schedulers: 1, Dispatcher: cfg})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.WaitForLeader(ctx, nil); err != nil {
		t.Fatal(err)
	}
	cl := c.NewClient("driver")
	for i := 0; i < 5; i++ {
		if _, err := cl.SubmitJob(ctx, &api.SubmitJobRequest{IdempotencyKey: fmt.Sprintf("bp-%d", i), Type: "t"}); err != nil {
			t.Fatal(err)
		}
	}
	_, err = cl.SubmitJob(ctx, &api.SubmitJobRequest{IdempotencyKey: "bp-overflow", Type: "t"})
	if !errors.Is(err, model.ErrQueueFull) || api.CodeOf(err) != api.CodeQueueFull {
		t.Fatalf("want QUEUE_FULL, got %v", err)
	}
	if r, err := cl.SubmitJob(ctx, &api.SubmitJobRequest{IdempotencyKey: "bp-3", Type: "t"}); err != nil || r.Created {
		t.Fatalf("replay of an admitted key must succeed under backpressure: %+v %v", r, err)
	}
	if _, err := cl.SubmitJob(ctx, &api.SubmitJobRequest{IdempotencyKey: "bp-3", Type: "other"}); !errors.Is(err, model.ErrDuplicateIdempotencyKey) {
		t.Fatalf("conflicting reuse of a key must be rejected, got %v", err)
	}
	if _, err := cl.RegisterWorker(ctx, &api.RegisterWorkerRequest{WorkerID: "w", Capacity: 2}); err != nil {
		t.Fatal(err)
	}
	p, err := cl.PollAssignments(ctx, &api.PollAssignmentsRequest{WorkerID: "w", MaxAssignments: 10})
	if err != nil || len(p.Assignments) != 2 {
		t.Fatalf("capacity 2 must cap the poll at 2, got %d (%v)", len(p.Assignments), err)
	}
	start := time.Now()
	p2, err := cl.PollAssignments(ctx, &api.PollAssignmentsRequest{WorkerID: "w", MaxAssignments: 10, WaitMs: 150})
	if err != nil || len(p2.Assignments) != 0 || time.Since(start) < 100*time.Millisecond {
		t.Fatalf("a full worker must long-poll and receive nothing: %d %v", len(p2.Assignments), err)
	}
	if _, err := cl.AckResult(ctx, &api.AckResultRequest{WorkerID: "w", AttemptID: p.Assignments[0].AttemptID, JobID: p.Assignments[0].JobID, Outcome: api.OutcomeSucceeded}); err != nil {
		t.Fatal(err)
	}
	if _, err := cl.SubmitJob(ctx, &api.SubmitJobRequest{IdempotencyKey: "bp-after-drain", Type: "t"}); err != nil {
		t.Fatalf("admission must reopen once backlog drains: %v", err)
	}
}

// TestRetryBackoffAndDeadLetterExhaustion runs poison, permanent-failure and flaky jobs through real workers.
func TestRetryBackoffAndDeadLetterExhaustion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cfg := fastCfg()
	cfg.RetryBaseBackoff, cfg.RetryMaxBackoff = 20*time.Millisecond, 80*time.Millisecond
	c, err := cluster.New(cluster.Config{Schedulers: 1, Workers: 2, WorkerConcurrency: 4, Dispatcher: cfg, WorkerPollWait: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	leader, err := c.WaitForLeader(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	cl := c.NewClient("driver")
	submit := func(key string, p worker.SimPayload, maxAttempts int32) string {
		b, _ := json.Marshal(p)
		r, err := cl.SubmitJob(ctx, &api.SubmitJobRequest{IdempotencyKey: key, Type: "sim", Payload: b, MaxAttempts: maxAttempts})
		if err != nil {
			t.Fatal(err)
		}
		return r.Job.ID
	}
	poison := submit("poison", worker.SimPayload{Kind: "poison", Poison: true}, 3)
	permanent := submit("permanent", worker.SimPayload{Kind: "poison", Poison: true, Permanent: true}, 5)
	flaky := submit("flaky", worker.SimPayload{Kind: "flaky", FailAttempts: 2}, 5)
	waitFor(t, 20*time.Second, "all three jobs terminal", func() bool {
		for _, id := range []string{poison, permanent, flaky} {
			if j, _ := c.Store.GetJob(ctx, id); !j.Status.IsTerminal() {
				return false
			}
		}
		return true
	})
	check := func(id string, status model.JobStatus, attempts int) {
		j, _ := c.Store.GetJob(ctx, id)
		atts, _ := c.Store.ListAttempts(ctx, id)
		if j.Status != status || j.Attempts != attempts || len(atts) != attempts {
			t.Fatalf("job %s: status=%s attempts=%d/%d, want %s/%d (%s)", id, j.Status, j.Attempts, len(atts), status, attempts, j.LastError)
		}
		for i := 1; i < len(atts); i++ {
			if atts[i].StartedAt.Before(atts[i-1].FinishedAt) {
				t.Fatalf("job %s: attempt %d started before attempt %d finished", id, i+1, i)
			}
		}
	}
	check(poison, model.StatusDeadLetter, 3)
	check(permanent, model.StatusDeadLetter, 1)
	check(flaky, model.StatusSucceeded, 3)
	m := leader.Metrics
	if dlq, retried := telemetry.CounterValue(m.JobsDLQ), telemetry.CounterValue(m.JobsRetried); dlq != 2 || retried != 4 {
		t.Fatalf("metrics: dlq=%v (want 2) retried=%v (want 4: 2 poison + 2 flaky)", dlq, retried)
	}
	assertExactlyOnce(t, ctx, c.Store, nil, []string{poison, permanent}, model.StatusDeadLetter)
}
