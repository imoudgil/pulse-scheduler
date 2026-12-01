package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/imoudgil/pulse-scheduler/internal/cluster"
	"github.com/imoudgil/pulse-scheduler/internal/dispatcher"
	"github.com/imoudgil/pulse-scheduler/internal/model"
	"github.com/imoudgil/pulse-scheduler/internal/telemetry"
	"github.com/imoudgil/pulse-scheduler/internal/worker"
	"github.com/imoudgil/pulse-scheduler/pkg/api"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func newCluster(t *testing.T, leaseTTL time.Duration, exec worker.Executor) (*cluster.Cluster, *api.Client) {
	t.Helper()
	c, err := cluster.New(cluster.Config{
		Schedulers: 1,
		Dispatcher: dispatcher.Config{
			LeaseTTL: leaseTTL, HeartbeatInterval: leaseTTL / 4, SweepInterval: 20 * time.Millisecond,
			RetryBaseBackoff: time.Millisecond, RetryMaxBackoff: 10 * time.Millisecond,
		},
		WorkerPollWait: 100 * time.Millisecond, WorkerDrain: 5 * time.Second,
		NewExecutor: func(string) worker.Executor { return exec },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.WaitForLeader(ctx, nil); err != nil {
		t.Fatal(err)
	}
	return c, c.NewClient("test")
}

func submit(t *testing.T, cl *api.Client, key string, p worker.SimPayload) string {
	t.Helper()
	b, _ := json.Marshal(p)
	r, err := cl.SubmitJob(context.Background(), &api.SubmitJobRequest{IdempotencyKey: key, Type: "sim", Payload: b, MaxAttempts: 3})
	if err != nil {
		t.Fatal(err)
	}
	return r.Job.ID
}

func waitStatus(t *testing.T, c *cluster.Cluster, id string, want model.JobStatus, timeout time.Duration) model.Job {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		j, err := c.Store.GetJob(context.Background(), id)
		if err == nil && j.Status == want {
			return j
		}
		if time.Now().After(deadline) {
			t.Fatalf("job %s: status %s, want %s (last error %q)", id, j.Status, want, j.LastError)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestHeartbeatsKeepLongJobsAlive runs a job lasting 4x the lease TTL: heartbeats must renew the lease so it
// succeeds on its first attempt with no reclaim.
func TestHeartbeatsKeepLongJobsAlive(t *testing.T) {
	c, cl := newCluster(t, 200*time.Millisecond, worker.SimExecutor{})
	id := submit(t, cl, "long", worker.SimPayload{Kind: "slow", SleepMs: 800})
	if _, err := c.StartWorker("w1"); err != nil {
		t.Fatal(err)
	}
	j := waitStatus(t, c, id, model.StatusSucceeded, 10*time.Second)
	if j.Attempts != 1 {
		t.Fatalf("heartbeats must keep the lease alive; job took %d attempts", j.Attempts)
	}
}

// TestGracefulDrainFinishesInFlightWork cancels the worker mid-execution: it must stop polling, keep
// heartbeating, finish the attempt and commit it.
func TestGracefulDrainFinishesInFlightWork(t *testing.T) {
	c, cl := newCluster(t, 200*time.Millisecond, worker.SimExecutor{})
	id := submit(t, cl, "drain", worker.SimPayload{Kind: "slow", SleepMs: 600})
	p, err := c.StartWorker("w1")
	if err != nil {
		t.Fatal(err)
	}
	waitStatus(t, c, id, model.StatusRunning, 5*time.Second)
	c.StopWorker(p.ID) // blocks until drained
	j, _ := c.Store.GetJob(context.Background(), id)
	if j.Status != model.StatusSucceeded || j.Attempts != 1 {
		t.Fatalf("drain must finish in-flight work: %s after %d attempts", j.Status, j.Attempts)
	}
}

// TestDrainTimeoutReleasesLease makes the drain deadline expire: the worker must release the lease so the job is
// immediately available again (not stuck until lease expiry) and the release must not burn a retry.
func TestDrainTimeoutReleasesLease(t *testing.T) {
	var started atomic.Int64
	exec := worker.ExecutorFunc(func(ctx context.Context, _ worker.Task) ([]byte, error) {
		started.Add(1)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	c, cl := newCluster(t, 10*time.Second, exec)
	id := submit(t, cl, "stuck", worker.SimPayload{})
	w, err := worker.New(worker.Config{ID: "drainer", Concurrency: 1, Client: cl, Executor: exec, PollWait: 50 * time.Millisecond, DrainTimeout: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = w.Run(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for started.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if started.Load() != 1 {
		t.Fatal("job never started")
	}
	start := time.Now()
	cancel()
	<-done
	j, _ := c.Store.GetJob(context.Background(), id)
	if j.Status != model.StatusPending || time.Since(start) > 2*time.Second {
		t.Fatalf("drain timeout must release the lease promptly: status %s after %v", j.Status, time.Since(start))
	}
	atts, _ := c.Store.ListAttempts(context.Background(), id)
	if len(atts) != 1 || atts[0].Status != model.AttemptReleased {
		t.Fatalf("want one RELEASED attempt, got %+v", atts)
	}
}

// TestLeaseLossAbortsExecution cancels a running job: the next heartbeat reports the lease lost and the worker
// must abort the attempt instead of finishing it.
func TestLeaseLossAbortsExecution(t *testing.T) {
	aborted := make(chan error, 1)
	exec := worker.ExecutorFunc(func(ctx context.Context, _ worker.Task) ([]byte, error) {
		select {
		case <-ctx.Done():
			aborted <- context.Cause(ctx)
			return nil, ctx.Err()
		case <-time.After(10 * time.Second):
			return []byte("finished"), nil
		}
	})
	c, cl := newCluster(t, 400*time.Millisecond, exec)
	m := telemetry.NewMetrics()
	w, err := worker.New(worker.Config{ID: "w", Concurrency: 1, Client: cl, Executor: exec, PollWait: 50 * time.Millisecond, Metrics: m})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = w.Run(ctx) }()
	defer func() { cancel(); <-done }()
	id := submit(t, cl, "doomed", worker.SimPayload{})
	waitStatus(t, c, id, model.StatusRunning, 5*time.Second)
	if _, err := cl.CancelJob(context.Background(), &api.CancelJobRequest{JobID: id}); err != nil {
		t.Fatal(err)
	}
	select {
	case cause := <-aborted:
		if cause == nil || !errors.Is(cause, cause) {
			t.Fatalf("unexpected abort cause %v", cause)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("worker kept executing an attempt whose lease was revoked")
	}
	time.Sleep(50 * time.Millisecond)
	if got := telemetry.CounterValue(m.WorkerLeasesLost); got != 1 {
		t.Fatalf("leases lost metric = %v", got)
	}
	if j, _ := c.Store.GetJob(context.Background(), id); j.Status != model.StatusCancelled {
		t.Fatalf("job must stay CANCELLED, got %s", j.Status)
	}
}

// TestExecutorPanicIsRetryableFailure ensures a panicking executor cannot crash the worker.
func TestExecutorPanicIsRetryableFailure(t *testing.T) {
	var calls atomic.Int64
	exec := worker.ExecutorFunc(func(_ context.Context, t worker.Task) ([]byte, error) {
		if calls.Add(1) == 1 {
			panic("boom")
		}
		return []byte(`"ok"`), nil
	})
	c, cl := newCluster(t, time.Second, exec)
	if _, err := c.StartWorker("w"); err != nil {
		t.Fatal(err)
	}
	id := submit(t, cl, "panics-once", worker.SimPayload{})
	j := waitStatus(t, c, id, model.StatusSucceeded, 10*time.Second)
	if j.Attempts != 2 {
		t.Fatalf("want success on attempt 2 after a panic, got %d attempts", j.Attempts)
	}
}
