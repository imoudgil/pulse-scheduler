package chaos_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/imoudgil/pulse-scheduler/internal/chaos"
	"github.com/imoudgil/pulse-scheduler/internal/cluster"
	"github.com/imoudgil/pulse-scheduler/internal/dispatcher"
	"github.com/imoudgil/pulse-scheduler/internal/model"
	"github.com/imoudgil/pulse-scheduler/internal/telemetry"
	"github.com/imoudgil/pulse-scheduler/internal/worker"
	"github.com/imoudgil/pulse-scheduler/pkg/api"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

const (
	totalJobs  = 1000
	schedulers = 2
	workers    = 4
)

// Report is the structured outcome of one chaos run (written to $PULSE_CHAOS_REPORT as JSON when set).
type Report struct {
	Seed                       uint64    `json:"seed"`
	WallClockSec               float64   `json:"wall_clock_sec"`
	Jobs                       int       `json:"jobs"`
	Succeeded                  int       `json:"succeeded"`
	DeadLettered               int       `json:"dead_lettered"`
	PoisonJobs                 int       `json:"poison_jobs"`
	LostJobs                   int       `json:"lost_jobs"`
	DuplicateFinalCommits      int       `json:"duplicate_final_commits"`
	StaleFencingRejections     int       `json:"stale_fencing_rejections"`
	LeaderCrashes              int       `json:"leader_crashes"`
	LeaderPartitions           int       `json:"leader_partitions"`
	WorkerCrashes              int       `json:"worker_crashes"`
	CrashFailoverRecoveryMs    []float64 `json:"crash_failover_recovery_ms"`
	PartitionFailoverRecovery  []float64 `json:"partition_failover_recovery_ms"`
	MaxFailoverRecoveryMs      float64   `json:"max_failover_recovery_ms"`
	MeanFailoverRecoveryMs     float64   `json:"mean_failover_recovery_ms"`
	ThroughputJobsPerSec       float64   `json:"throughput_jobs_per_sec"`
	LatencyP50Ms               float64   `json:"latency_p50_ms"`
	LatencyP95Ms               float64   `json:"latency_p95_ms"`
	LatencyP99Ms               float64   `json:"latency_p99_ms"`
	LatencyMaxMs               float64   `json:"latency_max_ms"`
	RPCRequests                int64     `json:"rpc_requests"`
	DroppedRequests            int64     `json:"dropped_requests"`
	LostResponses              int64     `json:"lost_responses"`
	LatencySpikes              int64     `json:"latency_spikes"`
	IdempotentSubmitReplays    int64     `json:"idempotent_submit_replays"`
	Executions                 int       `json:"executions"`
	SuppressedZombieExecutions int       `json:"suppressed_zombie_executions"`
	LeasesReaped               int       `json:"leases_reaped"`
	JobsRetried                int       `json:"jobs_retried"`
}

type plan struct {
	key         string
	payload     worker.SimPayload
	maxAttempts int32
}

type sample struct {
	kind     string
	recovery time.Duration
}

type harness struct {
	t   *testing.T
	c   *cluster.Cluster
	rng *rand.Rand
	rmu sync.Mutex

	tmu        sync.Mutex
	transports []*chaos.FaultTransport

	emu    sync.Mutex
	events []dispatcher.LeadershipEvent

	smu     sync.Mutex
	samples []sample

	leaderCrashes, partitions, workerCrashes atomic.Int64
}

func (h *harness) intn(n int) int {
	h.rmu.Lock()
	defer h.rmu.Unlock()
	return h.rng.IntN(n)
}

func (h *harness) float() float64 {
	h.rmu.Lock()
	defer h.rmu.Unlock()
	return h.rng.Float64()
}

func (h *harness) between(lo, hi time.Duration) time.Duration {
	return lo + time.Duration(h.intn(int(hi-lo)))
}

func (h *harness) wrap(_ string, base http.RoundTripper) http.RoundTripper {
	h.rmu.Lock()
	seed := h.rng.Uint64()
	h.rmu.Unlock()
	ft := chaos.NewFaultTransport(base, seed)
	ft.Enable(chaos.FaultConfig{
		DropRate:  0.05 + 0.05*float64(seed%1000)/1000, // 5–10 % per client
		SpikeRate: 0.10, SpikeMin: 50 * time.Millisecond, SpikeMax: 300 * time.Millisecond,
	})
	h.tmu.Lock()
	h.transports = append(h.transports, ft)
	h.tmu.Unlock()
	return ft
}

func (h *harness) onLeadership(ev dispatcher.LeadershipEvent) {
	h.emu.Lock()
	defer h.emu.Unlock()
	h.events = append(h.events, ev)
}

func (h *harness) electedAfter(t0 time.Time, exclude string) (dispatcher.LeadershipEvent, bool) {
	h.emu.Lock()
	defer h.emu.Unlock()
	for _, ev := range h.events {
		if ev.Leader && ev.NodeID != exclude && ev.At.After(t0) {
			return ev, true
		}
	}
	return dispatcher.LeadershipEvent{}, false
}

// awaitElected waits for the leadership event of the replacement leader. WaitForLeader can observe IsLeader()
// before the dispatcher has emitted its event, so the event is polled briefly.
func (h *harness) awaitElected(t0 time.Time, exclude string) (dispatcher.LeadershipEvent, bool) {
	deadline := time.Now().Add(2 * time.Second)
	for {
		if ev, ok := h.electedAfter(t0, exclude); ok || time.Now().After(deadline) {
			return ev, ok
		}
		time.Sleep(time.Millisecond)
	}
}

func (h *harness) record(kind string, d time.Duration) {
	h.smu.Lock()
	defer h.smu.Unlock()
	h.samples = append(h.samples, sample{kind: kind, recovery: d})
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

func waitCtx(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}

// partitionLeader cuts the leader off from the election (split-brain attempt). The zombie must be fenced by the
// store as soon as the new leader registers its token.
func (h *harness) partitionLeader() {
	old := h.c.Leader()
	if old == nil {
		return
	}
	staleBefore := telemetry.CounterValue(old.Metrics.StaleFencingRejections)
	t0 := time.Now()
	h.c.Election.Partition(old.ID)
	defer h.c.Election.Heal(old.ID)
	h.partitions.Add(1)
	ctx, cancel := waitCtx(10 * time.Second)
	defer cancel()
	if _, err := h.c.WaitForLeader(ctx, old); err != nil {
		h.t.Errorf("no leader after partitioning %s: %v", old.ID, err)
		return
	}
	if ev, ok := h.awaitElected(t0, old.ID); ok {
		h.record("partition", ev.At.Sub(t0))
	} else {
		h.t.Errorf("no leadership event after partitioning %s", old.ID)
	}
	for ctx.Err() == nil && telemetry.CounterValue(old.Metrics.StaleFencingRejections) <= staleBefore {
		time.Sleep(5 * time.Millisecond)
	}
	if telemetry.CounterValue(old.Metrics.StaleFencingRejections) <= staleBefore {
		h.t.Errorf("zombie %s was never fenced out", old.ID)
	}
}

// crashLeader hard-kills the active leader and restarts it later as a standby.
func (h *harness) crashLeader() {
	old := h.c.Leader()
	if old == nil {
		return
	}
	t0 := time.Now()
	h.c.KillNode(old)
	h.leaderCrashes.Add(1)
	defer func() {
		time.Sleep(h.between(300*time.Millisecond, 900*time.Millisecond))
		if err := h.c.RestartNode(old); err != nil {
			h.t.Errorf("restart %s: %v", old.ID, err)
		}
	}()
	ctx, cancel := waitCtx(10 * time.Second)
	defer cancel()
	if _, err := h.c.WaitForLeader(ctx, old); err != nil {
		h.t.Errorf("no leader after crashing %s: %v", old.ID, err)
		return
	}
	if ev, ok := h.awaitElected(t0, old.ID); ok {
		h.record("crash", ev.At.Sub(t0))
	} else {
		h.t.Errorf("no leadership event after crashing %s", old.ID)
	}
}

// crashWorker hard-kills a random worker (leases are abandoned) and starts a replacement.
func (h *harness) crashWorker() {
	ws := h.c.Workers()
	if len(ws) == 0 {
		return
	}
	victim := ws[h.intn(len(ws))]
	h.c.KillWorker(victim.ID)
	h.workerCrashes.Add(1)
	time.Sleep(h.between(100*time.Millisecond, 500*time.Millisecond))
	if _, err := h.c.StartWorker(h.c.NextWorkerID("worker")); err != nil {
		h.t.Errorf("restart worker: %v", err)
	}
}

// runInjector applies a scripted fault sequence (guaranteeing every fault class occurs under load) and then
// random faults until ctx ends. Every fault restores the cluster before the next one starts.
func (h *harness) runInjector(ctx context.Context, scriptedDone chan<- struct{}) {
	script := []func(){h.partitionLeader, h.crashWorker, h.crashLeader, h.crashWorker, h.partitionLeader, h.crashLeader}
	sleepCtx(ctx, 300*time.Millisecond)
	for i := 0; ctx.Err() == nil || i < len(script); i++ {
		switch {
		case i < len(script):
			script[i]()
			if i == len(script)-1 {
				close(scriptedDone)
			}
		default:
			switch r := h.float(); {
			case r < 0.5:
				h.crashWorker()
			case r < 0.75:
				h.crashLeader()
			default:
				h.partitionLeader()
			}
		}
		if i >= len(script)-1 && ctx.Err() != nil {
			return
		}
		sleepCtx(ctx, h.between(200*time.Millisecond, 600*time.Millisecond))
	}
}

func makePlans(rng *rand.Rand) []plan {
	plans := make([]plan, totalJobs)
	for i := range plans {
		p := plan{key: fmt.Sprintf("chaos-job-%04d", i), maxAttempts: 12}
		switch r := rng.Float64(); {
		case r < 0.70:
			p.payload = worker.SimPayload{Kind: "fast", SleepMs: 1 + rng.IntN(5)}
		case r < 0.85:
			p.payload = worker.SimPayload{Kind: "slow", SleepMs: 50 + rng.IntN(101)}
		case r < 0.95:
			p.payload = worker.SimPayload{Kind: "flaky", SleepMs: 1 + rng.IntN(10), FailAttempts: 1 + rng.IntN(2)}
		default:
			p.payload = worker.SimPayload{Kind: "poison", SleepMs: 1, Poison: true}
			p.maxAttempts = 3
		}
		plans[i] = p
	}
	return plans
}

func percentile(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(q*float64(len(sorted)))) - 1
	return sorted[min(max(idx, 0), len(sorted)-1)]
}

func ms(d time.Duration) float64 { return math.Round(float64(d)/float64(time.Millisecond)*10) / 10 }

// TestChaosSimulation runs 2 schedulers and 4 workers over real loopback HTTP/2 while injecting RPC drops (5–10 %),
// latency spikes (50–300 ms), worker crashes, leader crashes and leader partitions (split-brain attempts), and
// proves: 0 lost jobs, 0 duplicate final commits, and at least one stale fencing-token rejection.
func TestChaosSimulation(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos simulation skipped in -short mode")
	}
	seed := uint64(time.Now().UnixNano())
	if s := os.Getenv("PULSE_CHAOS_SEED"); s != "" {
		v, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		seed = v
	}
	t.Logf("chaos seed %d (reproduce the fault schedule with PULSE_CHAOS_SEED=%d)", seed, seed)
	h := &harness{t: t, rng: rand.New(rand.NewPCG(seed, seed>>1|1))}
	ledger := worker.NewLedger()
	c, err := cluster.New(cluster.Config{
		Schedulers: schedulers, Workers: workers, WorkerConcurrency: 8, ElectionTTL: 300 * time.Millisecond,
		Dispatcher: dispatcher.Config{
			LeaseTTL: 1500 * time.Millisecond, HeartbeatInterval: 300 * time.Millisecond, SweepInterval: 50 * time.Millisecond,
			RetryBaseBackoff: 25 * time.Millisecond, RetryMaxBackoff: 400 * time.Millisecond, MaxPollWait: 500 * time.Millisecond,
			MaxBacklog: 5000,
		},
		WorkerPollWait: 300 * time.Millisecond, WorkerDrain: 5 * time.Second,
		WrapTransport:      h.wrap,
		NewExecutor:        func(string) worker.Executor { return worker.SimExecutor{Ledger: ledger} },
		OnLeadershipChange: h.onLeadership,
	})
	if err != nil {
		t.Fatal(err)
	}
	h.c = c
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	if _, err := c.WaitForLeader(ctx, nil); err != nil {
		t.Fatal(err)
	}

	h.rmu.Lock()
	plans := makePlans(h.rng)
	h.rmu.Unlock()
	poison := map[string]bool{}
	for _, p := range plans {
		if p.payload.Poison {
			poison[p.key] = true
		}
	}

	injCtx, stopInjector := context.WithCancel(ctx)
	scriptedDone := make(chan struct{})
	injDone := make(chan struct{})
	start := time.Now()
	go func() {
		defer close(injDone)
		h.runInjector(injCtx, scriptedDone)
	}()

	// Submit at a paced rate so every scripted fault lands while the cluster is under load.
	ids := make([]string, totalJobs)
	var replays atomic.Int64
	var wg sync.WaitGroup
	const submitters = 8
	for g := 0; g < submitters; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			cl := c.NewClient(fmt.Sprintf("submitter-%d", g))
			for i := g; i < totalJobs; i += submitters {
				p := plans[i]
				body, _ := json.Marshal(p.payload)
				req := &api.SubmitJobRequest{IdempotencyKey: p.key, Type: "sim", Payload: body, MaxAttempts: p.maxAttempts}
				for {
					resp, err := cl.SubmitJob(ctx, req)
					if err == nil {
						ids[i] = resp.Job.ID
						if !resp.Created {
							replays.Add(1) // response was lost, retry deduplicated by idempotency key
						}
						break
					}
					if ctx.Err() != nil {
						t.Errorf("submit %s: %v", p.key, err)
						return
					}
					time.Sleep(20 * time.Millisecond)
				}
				time.Sleep(time.Duration(25+i%15) * time.Millisecond)
			}
		}(g)
	}
	wg.Wait()

	terminal := func() int {
		s, _ := c.Store.Stats(ctx)
		return s.ByStatus[model.StatusSucceeded] + s.ByStatus[model.StatusDeadLetter] + s.ByStatus[model.StatusCancelled]
	}
	for terminal() < totalJobs && ctx.Err() == nil {
		time.Sleep(20 * time.Millisecond)
	}
	select {
	case <-scriptedDone:
	case <-ctx.Done():
	}
	converged := time.Now()
	stopInjector()
	<-injDone
	if ctx.Err() != nil {
		s, _ := c.Store.Stats(context.Background())
		t.Fatalf("did not converge: %v", s.ByStatus)
	}

	// ---- Assertions -------------------------------------------------------------------------------------------
	rep := Report{Seed: seed, Jobs: totalJobs, WallClockSec: math.Round(converged.Sub(start).Seconds()*100) / 100}
	if s, _ := c.Store.Stats(ctx); s.Total() != totalJobs {
		t.Fatalf("idempotency violated: %d jobs stored for %d keys", s.Total(), totalJobs)
	}
	commits := c.Store.TerminalCommits()
	var (
		latencies             []time.Duration
		firstCreate, lastDone time.Time
		lost                  []string
	)
	for i, id := range ids {
		j, err := c.Store.GetJob(ctx, id)
		if err != nil {
			t.Fatalf("job %s: %v", plans[i].key, err)
		}
		want := model.StatusSucceeded
		if poison[j.IdempotencyKey] {
			want = model.StatusDeadLetter
			rep.PoisonJobs++
		}
		if j.Status != want {
			lost = append(lost, fmt.Sprintf("%s=%s(%s)", j.IdempotencyKey, j.Status, j.LastError))
		}
		if commits[id] != 1 {
			rep.DuplicateFinalCommits += max(commits[id]-1, 0)
			t.Errorf("job %s committed %d times", j.IdempotencyKey, commits[id])
		}
		switch j.Status {
		case model.StatusSucceeded:
			rep.Succeeded++
			atts, _ := c.Store.ListAttempts(ctx, id)
			succ := 0
			for _, a := range atts {
				if a.Status == model.AttemptSucceeded {
					succ++
				}
			}
			if succ != 1 {
				rep.DuplicateFinalCommits++
				t.Errorf("job %s has %d SUCCEEDED attempts", j.IdempotencyKey, succ)
			}
			var r worker.SimResult
			if err := json.Unmarshal(j.Result, &r); err != nil || r.AttemptID != j.CurrentAttemptID {
				t.Errorf("job %s: committed result does not belong to the committing attempt", j.IdempotencyKey)
			}
			for _, e := range ledger.Executions(id) {
				if e.Err == "" && e.AttemptID != j.CurrentAttemptID {
					rep.SuppressedZombieExecutions++ // executed successfully, but its commit was fenced/rejected
				}
			}
		case model.StatusDeadLetter:
			rep.DeadLettered++
		}
		if firstCreate.IsZero() || j.CreatedAt.Before(firstCreate) {
			firstCreate = j.CreatedAt
		}
		if j.FinishedAt.After(lastDone) {
			lastDone = j.FinishedAt
		}
		latencies = append(latencies, j.FinishedAt.Sub(j.CreatedAt))
	}
	rep.LostJobs = len(lost)
	if len(lost) > 0 {
		t.Errorf("%d lost/misrouted jobs: %s", len(lost), strings.Join(lost[:min(len(lost), 10)], ", "))
	}

	var stale, reaped, retried float64
	for _, n := range c.Nodes() {
		stale += telemetry.CounterValue(n.Metrics.StaleFencingRejections)
		reaped += telemetry.CounterValue(n.Metrics.LeasesReaped)
		retried += telemetry.CounterValue(n.Metrics.JobsRetried)
	}
	rep.StaleFencingRejections, rep.LeasesReaped, rep.JobsRetried = int(stale), int(reaped), int(retried)
	if stale < 1 {
		t.Error("expected at least one stale fencing-token rejection under split-brain")
	}
	rep.LeaderCrashes, rep.LeaderPartitions, rep.WorkerCrashes = int(h.leaderCrashes.Load()), int(h.partitions.Load()), int(h.workerCrashes.Load())
	if rep.LeaderCrashes < 1 || rep.LeaderPartitions < 1 || rep.WorkerCrashes < 1 {
		t.Errorf("fault coverage incomplete: %+v", rep)
	}

	// ---- Metrics ----------------------------------------------------------------------------------------------
	h.smu.Lock()
	var sum, worst time.Duration
	for _, s := range h.samples {
		if s.kind == "crash" {
			rep.CrashFailoverRecoveryMs = append(rep.CrashFailoverRecoveryMs, ms(s.recovery))
		} else {
			rep.PartitionFailoverRecovery = append(rep.PartitionFailoverRecovery, ms(s.recovery))
		}
		sum += s.recovery
		worst = max(worst, s.recovery)
	}
	if n := len(h.samples); n > 0 {
		rep.MeanFailoverRecoveryMs, rep.MaxFailoverRecoveryMs = ms(sum/time.Duration(n)), ms(worst)
	}
	h.smu.Unlock()
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	rep.LatencyP50Ms, rep.LatencyP95Ms = ms(percentile(latencies, 0.50)), ms(percentile(latencies, 0.95))
	rep.LatencyP99Ms, rep.LatencyMaxMs = ms(percentile(latencies, 0.99)), ms(latencies[len(latencies)-1])
	rep.ThroughputJobsPerSec = math.Round(float64(totalJobs)/lastDone.Sub(firstCreate).Seconds()*10) / 10
	h.tmu.Lock()
	for _, ft := range h.transports {
		rep.RPCRequests += ft.Requests.Load()
		rep.DroppedRequests += ft.DroppedRequests.Load()
		rep.LostResponses += ft.LostResponses.Load()
		rep.LatencySpikes += ft.Spikes.Load()
	}
	h.tmu.Unlock()
	rep.IdempotentSubmitReplays = replays.Load()
	rep.Executions = ledger.Total()

	out, _ := json.MarshalIndent(rep, "", "  ")
	t.Logf("chaos report:\n%s", out)
	if path := os.Getenv("PULSE_CHAOS_REPORT"); path != "" {
		if err := os.WriteFile(path, out, 0o644); err != nil {
			t.Errorf("write report: %v", err)
		}
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatal("chaos run exceeded its time budget")
	}
}
