// Package worker is the job execution runtime: a bounded goroutine pool that long-polls the leader for leases,
// renews them through heartbeats while executing, commits outcomes with idempotent acks, and drains gracefully
// on shutdown (finishing in-flight work, or releasing leases that do not finish within the drain timeout).
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/imoudgil/pulse-scheduler/internal/model"
	"github.com/imoudgil/pulse-scheduler/internal/telemetry"
	"github.com/imoudgil/pulse-scheduler/pkg/api"
)

// Task is one leased attempt handed to an Executor.
type Task struct {
	WorkerID  string
	JobID     string
	AttemptID string
	AttemptNo int
	Type      string
	Payload   []byte
	Timeout   time.Duration
}

// Executor runs tasks. It must honour ctx cancellation (lease loss, timeout, drain deadline, crash).
type Executor interface {
	Execute(ctx context.Context, t Task) ([]byte, error)
}

// ExecutorFunc adapts a function to Executor.
type ExecutorFunc func(ctx context.Context, t Task) ([]byte, error)

// Execute implements Executor.
func (f ExecutorFunc) Execute(ctx context.Context, t Task) ([]byte, error) { return f(ctx, t) }

type permanentError struct{ err error }

func (e permanentError) Error() string { return "permanent: " + e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// Permanent marks err as non-retryable: the job goes straight to DEAD_LETTER.
func Permanent(err error) error { return permanentError{err: err} }

// IsPermanent reports whether err was marked with Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

// Config tunes a Worker.
type Config struct {
	ID          string
	Addr        string
	Concurrency int
	Client      api.SchedulerService
	Executor    Executor
	// PollWait is the long-poll duration (default 1s).
	PollWait time.Duration
	// HeartbeatInterval overrides the scheduler-suggested interval.
	HeartbeatInterval time.Duration
	// DrainTimeout bounds graceful shutdown before remaining leases are released (default 10s).
	DrainTimeout time.Duration
	// AckTimeout bounds the total time spent retrying one ack (default 15s).
	AckTimeout time.Duration
	// RetryBackoff is the pause after a failed poll/register (default 100ms).
	RetryBackoff time.Duration
	Logger       *slog.Logger
	Metrics      *telemetry.Metrics
}

var (
	errLeaseLost    = errors.New("lease lost")
	errDrainTimeout = errors.New("drain timeout: releasing lease")
)

// Worker is a worker process.
type Worker struct {
	cfg     Config
	log     *slog.Logger
	metrics *telemetry.Metrics

	hardCtx    context.Context
	hardCancel context.CancelFunc

	mu       sync.Mutex
	active   map[string]*task
	slotFree chan struct{}
	tasks    sync.WaitGroup

	hbInterval time.Duration
}

type task struct {
	a      api.Assignment
	cancel context.CancelCauseFunc
}

// New returns a Worker.
func New(cfg Config) (*Worker, error) {
	if cfg.ID == "" || cfg.Client == nil || cfg.Executor == nil || cfg.Concurrency <= 0 {
		return nil, fmt.Errorf("%w: worker id, client, executor and positive concurrency are required", model.ErrInvalidArgument)
	}
	if cfg.PollWait <= 0 {
		cfg.PollWait = time.Second
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = 10 * time.Second
	}
	if cfg.AckTimeout <= 0 {
		cfg.AckTimeout = 15 * time.Second
	}
	if cfg.RetryBackoff <= 0 {
		cfg.RetryBackoff = 100 * time.Millisecond
	}
	if cfg.Logger == nil {
		cfg.Logger = telemetry.DiscardLogger()
	}
	if cfg.Metrics == nil {
		cfg.Metrics = telemetry.NewMetrics()
	}
	hard, cancel := context.WithCancel(context.Background())
	return &Worker{
		cfg: cfg, log: cfg.Logger.With("component", "worker", "worker_id", cfg.ID), metrics: cfg.Metrics,
		hardCtx: hard, hardCancel: cancel, active: make(map[string]*task), slotFree: make(chan struct{}, 1),
	}, nil
}

// ID returns the worker id.
func (w *Worker) ID() string { return w.cfg.ID }

// Kill simulates a crash (SIGKILL): execution stops immediately, nothing is acked or released, heartbeats stop.
// The scheduler reclaims the leases once they expire.
func (w *Worker) Kill() { w.hardCancel() }

// ActiveAttempts returns the attempts currently executing.
func (w *Worker) ActiveAttempts() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	ids := make([]string, 0, len(w.active))
	for id := range w.active {
		ids = append(ids, id)
	}
	return ids
}

func (w *Worker) activeCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.active)
}

// Run registers, then polls and executes until ctx is cancelled (graceful drain) or Kill is called. It returns
// only after every goroutine it started has exited.
func (w *Worker) Run(ctx context.Context) error {
	defer w.hardCancel()
	runCtx, stopRun := mergeCancel(ctx, w.hardCtx)
	defer stopRun()
	if err := w.register(runCtx); err != nil {
		return nil // shut down before registration succeeded
	}

	hbCtx, hbCancel := context.WithCancel(w.hardCtx)
	var hbWG sync.WaitGroup
	hbWG.Add(1)
	go func() {
		defer hbWG.Done()
		w.heartbeatLoop(hbCtx)
	}()

	w.pollLoop(runCtx)

	// Drain: heartbeats keep leases alive while in-flight attempts finish.
	drained := make(chan struct{})
	go func() {
		w.tasks.Wait()
		close(drained)
	}()
	timer := time.NewTimer(w.cfg.DrainTimeout)
	select {
	case <-drained:
	case <-timer.C:
		w.log.Warn("drain timeout reached; releasing remaining leases", "active", w.activeCount())
		w.cancelAll(errDrainTimeout)
		<-drained
	case <-w.hardCtx.Done():
		<-drained
	}
	timer.Stop()
	hbCancel()
	hbWG.Wait()
	return nil
}

func (w *Worker) register(ctx context.Context) error {
	for attempt := 0; ; attempt++ {
		resp, err := w.cfg.Client.RegisterWorker(ctx, &api.RegisterWorkerRequest{
			WorkerID: w.cfg.ID, Addr: w.cfg.Addr, Capacity: int32(w.cfg.Concurrency),
		})
		if err == nil {
			w.mu.Lock()
			if w.cfg.HeartbeatInterval > 0 {
				w.hbInterval = w.cfg.HeartbeatInterval
			} else {
				w.hbInterval = max(time.Duration(resp.HeartbeatIntervalMs)*time.Millisecond, 10*time.Millisecond)
			}
			w.mu.Unlock()
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		w.log.Debug("register failed; retrying", "err", err, "attempt", attempt)
		if !sleepCtx(ctx, w.cfg.RetryBackoff) {
			return ctx.Err()
		}
	}
}

func (w *Worker) pollLoop(ctx context.Context) {
	for ctx.Err() == nil {
		free := w.cfg.Concurrency - w.activeCount()
		if free <= 0 {
			select {
			case <-w.slotFree:
			case <-ctx.Done():
				return
			}
			continue
		}
		resp, err := w.cfg.Client.PollAssignments(ctx, &api.PollAssignmentsRequest{
			WorkerID: w.cfg.ID, MaxAssignments: int32(free), WaitMs: w.cfg.PollWait.Milliseconds(),
		})
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if errors.Is(err, model.ErrUnknownWorker) {
				_ = w.register(ctx)
			}
			w.log.Debug("poll failed", "err", err)
			sleepCtx(ctx, w.cfg.RetryBackoff)
			continue
		}
		for _, a := range resp.Assignments {
			w.start(a)
		}
	}
}

func (w *Worker) start(a api.Assignment) {
	tctx, cancel := context.WithCancelCause(w.hardCtx)
	t := &task{a: a, cancel: cancel}
	w.mu.Lock()
	w.active[a.AttemptID] = t
	w.mu.Unlock()
	w.metrics.WorkerInFlight.Inc()
	w.tasks.Add(1)
	go w.run(tctx, t)
}

func (w *Worker) run(tctx context.Context, t *task) {
	defer w.tasks.Done()
	defer func() {
		w.mu.Lock()
		delete(w.active, t.a.AttemptID)
		w.mu.Unlock()
		t.cancel(nil)
		w.metrics.WorkerInFlight.Dec()
		select {
		case w.slotFree <- struct{}{}:
		default:
		}
	}()
	a := t.a
	execCtx := tctx
	if a.TimeoutMs > 0 {
		var cancel context.CancelFunc
		execCtx, cancel = context.WithTimeout(tctx, time.Duration(a.TimeoutMs)*time.Millisecond)
		defer cancel()
	}
	result, err := w.execute(execCtx, Task{
		WorkerID: w.cfg.ID, JobID: a.JobID, AttemptID: a.AttemptID, AttemptNo: int(a.AttemptNo),
		Type: a.Type, Payload: a.Payload, Timeout: time.Duration(a.TimeoutMs) * time.Millisecond,
	})
	cause := context.Cause(tctx)
	switch {
	case w.hardCtx.Err() != nil:
		return // crashed: no ack, the lease expires and the sweeper reclaims the job
	case errors.Is(cause, errLeaseLost):
		w.metrics.WorkerLeasesLost.Inc()
		w.log.Info("abandoned attempt after losing its lease", "job_id", a.JobID, "attempt_id", a.AttemptID)
		return
	case errors.Is(cause, errDrainTimeout):
		w.ack(a, api.OutcomeReleased, nil, "worker draining", true)
	case err == nil:
		w.ack(a, api.OutcomeSucceeded, result, "", false)
	default:
		msg := err.Error()
		if errors.Is(err, context.DeadlineExceeded) && execCtx.Err() != nil {
			msg = fmt.Sprintf("attempt timed out after %dms", a.TimeoutMs)
		}
		w.ack(a, api.OutcomeFailed, nil, msg, !IsPermanent(err))
	}
}

func (w *Worker) execute(ctx context.Context, t Task) (res []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("executor panic: %v", r)
		}
	}()
	return w.cfg.Executor.Execute(ctx, t)
}

// ack commits the outcome, retrying failover-class errors until AckTimeout. The attempt stays in the active set
// (and is therefore still heartbeated) until the ack resolves, so a leader failover does not expire the lease.
func (w *Worker) ack(a api.Assignment, outcome api.AttemptOutcome, result []byte, errMsg string, retryable bool) {
	ctx, cancel := context.WithTimeout(w.hardCtx, w.cfg.AckTimeout)
	defer cancel()
	req := &api.AckResultRequest{
		WorkerID: w.cfg.ID, AttemptID: a.AttemptID, JobID: a.JobID, Outcome: outcome,
		Result: result, Error: errMsg, Retryable: retryable,
	}
	for attempt := 0; ; attempt++ {
		resp, err := w.cfg.Client.AckResult(ctx, req)
		if err == nil {
			w.metrics.WorkerTasks.WithLabelValues(string(outcome)).Inc()
			w.log.Debug("ack committed", "job_id", a.JobID, "outcome", outcome, "job_status", resp.JobStatus, "duplicate", resp.Duplicate)
			return
		}
		switch {
		case errors.Is(err, model.ErrLeaseExpired), errors.Is(err, model.ErrInvalidTransition),
			errors.Is(err, model.ErrNotFound), errors.Is(err, model.ErrInvalidArgument):
			w.metrics.WorkerLeasesLost.Inc()
			w.log.Info("ack rejected: lease no longer owned", "job_id", a.JobID, "attempt_id", a.AttemptID, "err", err)
			return
		case ctx.Err() != nil:
			w.log.Warn("ack abandoned", "job_id", a.JobID, "attempt_id", a.AttemptID, "err", err)
			return
		}
		ceil := min(50*time.Millisecond<<min(attempt, 5), time.Second)
		if !sleepCtx(ctx, time.Duration(rand.Int64N(int64(ceil)))+time.Millisecond) {
			return
		}
	}
}

func (w *Worker) heartbeatLoop(ctx context.Context) {
	w.mu.Lock()
	interval := w.hbInterval
	w.mu.Unlock()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		hctx, cancel := context.WithTimeout(ctx, 2*interval)
		resp, err := w.cfg.Client.Heartbeat(hctx, &api.HeartbeatRequest{WorkerID: w.cfg.ID, ActiveAttemptIDs: w.ActiveAttempts()})
		cancel()
		if err != nil {
			if errors.Is(err, model.ErrUnknownWorker) && ctx.Err() == nil {
				rctx, rcancel := context.WithTimeout(ctx, 2*interval)
				_ = w.register(rctx)
				rcancel()
			}
			w.log.Debug("heartbeat failed", "err", err)
			continue
		}
		for _, id := range resp.LostAttemptIDs {
			w.cancelTask(id, errLeaseLost)
		}
	}
}

func (w *Worker) cancelTask(attemptID string, cause error) {
	w.mu.Lock()
	t := w.active[attemptID]
	w.mu.Unlock()
	if t != nil {
		t.cancel(cause)
	}
}

func (w *Worker) cancelAll(cause error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, t := range w.active {
		t.cancel(cause)
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func mergeCancel(ctx, other context.Context) (context.Context, context.CancelFunc) {
	merged, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(other, cancel)
	return merged, func() {
		stop()
		cancel()
	}
}
