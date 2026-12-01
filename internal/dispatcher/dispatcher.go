// Package dispatcher is the active/standby control plane. Every scheduler replica runs a Dispatcher; only the
// replica holding leadership (and therefore a valid fencing token) admits jobs, leases work to workers, renews
// leases and runs the lease-expiry sweeper. Any store write rejected with ErrStaleFencingToken makes the replica
// step down immediately.
package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/imoudgil/pulse-scheduler/internal/election"
	"github.com/imoudgil/pulse-scheduler/internal/model"
	"github.com/imoudgil/pulse-scheduler/internal/store"
	"github.com/imoudgil/pulse-scheduler/internal/telemetry"
)

// Config tunes a Dispatcher. Zero values take the documented defaults.
type Config struct {
	NodeID string
	// AdvertiseAddr is returned to clients as the leader hint.
	AdvertiseAddr string
	// LeaseTTL is the worker lease duration (default 10s).
	LeaseTTL time.Duration
	// HeartbeatInterval is suggested to workers (default LeaseTTL/3).
	HeartbeatInterval time.Duration
	// SweepInterval is the reaper/requeue cadence (default 250ms).
	SweepInterval time.Duration
	// SweepBatch bounds rows handled per sweep step (default 256).
	SweepBatch int
	// RetryBaseBackoff and RetryMaxBackoff parameterise full-jitter exponential backoff (defaults 200ms / 30s).
	RetryBaseBackoff time.Duration
	RetryMaxBackoff  time.Duration
	// MaxBacklog bounds non-terminal jobs; submissions beyond it fail with ErrQueueFull (default 100000; <0 = off).
	MaxBacklog int
	// DefaultMaxAttempts applies to submissions without max_attempts (default 5).
	DefaultMaxAttempts int
	// MaxPollWait caps long-poll waits (default 5s); PollRecheck is the claim re-check period (default 50ms).
	MaxPollWait time.Duration
	PollRecheck time.Duration
	// MaxAssignmentsPerPoll caps leases returned by one poll regardless of worker-supplied limits (default 256).
	MaxAssignmentsPerPoll int
	// WorkerGCAfter prunes workers silent for longer than this with no active lease (default 10m).
	WorkerGCAfter time.Duration
	// CampaignRetry is the pause after a failed campaign (default 500ms).
	CampaignRetry time.Duration
	// ResignTimeout bounds resignation on step-down/shutdown (default 2s).
	ResignTimeout time.Duration

	Logger  *slog.Logger
	Metrics *telemetry.Metrics
	// RandInt64N returns a uniform value in [0, n); defaults to math/rand/v2.Int64N. Used for backoff jitter.
	RandInt64N func(n int64) int64
	// OnLeadershipChange is invoked synchronously on every leadership transition. It must not block.
	OnLeadershipChange func(LeadershipEvent)
}

func (c *Config) applyDefaults() {
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&c.LeaseTTL, 10*time.Second)
	def(&c.HeartbeatInterval, c.LeaseTTL/3)
	def(&c.SweepInterval, 250*time.Millisecond)
	def(&c.RetryBaseBackoff, 200*time.Millisecond)
	def(&c.RetryMaxBackoff, 30*time.Second)
	def(&c.MaxPollWait, 5*time.Second)
	def(&c.PollRecheck, 50*time.Millisecond)
	def(&c.WorkerGCAfter, 10*time.Minute)
	def(&c.CampaignRetry, 500*time.Millisecond)
	def(&c.ResignTimeout, 2*time.Second)
	if c.SweepBatch <= 0 {
		c.SweepBatch = 256
	}
	if c.MaxAssignmentsPerPoll <= 0 {
		c.MaxAssignmentsPerPoll = 256
	}
	switch {
	case c.MaxBacklog == 0:
		c.MaxBacklog = 100_000
	case c.MaxBacklog < 0:
		c.MaxBacklog = 0
	}
	if c.DefaultMaxAttempts <= 0 {
		c.DefaultMaxAttempts = store.DefaultMaxAttempts
	}
	if c.Logger == nil {
		c.Logger = telemetry.DiscardLogger()
	}
	if c.Metrics == nil {
		c.Metrics = telemetry.NewMetrics()
	}
	if c.RandInt64N == nil {
		c.RandInt64N = rand.Int64N
	}
}

// LeadershipEvent describes a leadership transition of this node.
type LeadershipEvent struct {
	NodeID    string
	Leader    bool
	Token     model.FencingToken
	PrevToken model.FencingToken
	At        time.Time
	Cause     error
}

var errLeadershipLost = errors.New("leadership lost")

type leaderState struct {
	token  model.FencingToken
	ctx    context.Context
	cancel context.CancelCauseFunc
}

// Dispatcher is one scheduler replica.
type Dispatcher struct {
	cfg     Config
	store   store.Store
	elector election.Elector
	log     *slog.Logger
	metrics *telemetry.Metrics

	leader    atomic.Pointer[leaderState]
	wake      broadcaster
	sweepKick chan struct{}
	running   atomic.Bool
}

// New returns a Dispatcher. Call Run to start campaigning.
func New(cfg Config, st store.Store, el election.Elector) *Dispatcher {
	cfg.applyDefaults()
	return &Dispatcher{
		cfg:       cfg,
		store:     st,
		elector:   el,
		log:       cfg.Logger.With("component", "dispatcher", "node_id", cfg.NodeID),
		metrics:   cfg.Metrics,
		wake:      broadcaster{ch: make(chan struct{})},
		sweepKick: make(chan struct{}, 1),
	}
}

// Metrics returns the dispatcher's metrics.
func (d *Dispatcher) Metrics() *telemetry.Metrics { return d.metrics }

// Config returns the effective configuration.
func (d *Dispatcher) Config() Config { return d.cfg }

// Status is a point-in-time view of this replica.
type Status struct {
	NodeID string             `json:"node_id"`
	Leader bool               `json:"leader"`
	Token  model.FencingToken `json:"fencing_token"`
}

// Status reports whether this replica currently leads.
func (d *Dispatcher) Status() Status {
	s := Status{NodeID: d.cfg.NodeID}
	if ls := d.leader.Load(); ls != nil && ls.ctx.Err() == nil {
		s.Leader, s.Token = true, ls.token
	}
	return s
}

// IsLeader reports whether this replica currently leads.
func (d *Dispatcher) IsLeader() bool { return d.Status().Leader }

// Run campaigns for leadership and leads whenever elected, until ctx is cancelled. It always resigns the current
// term before returning or re-campaigning, and returns only after every goroutine it started has exited.
func (d *Dispatcher) Run(ctx context.Context) error {
	if !d.running.CompareAndSwap(false, true) {
		return errors.New("dispatcher already running")
	}
	defer d.running.Store(false)
	for {
		term, err := d.elector.Campaign(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, election.ErrClosed) {
				return nil
			}
			d.log.Warn("campaign failed", "err", err)
			if !sleepCtx(ctx, d.cfg.CampaignRetry) {
				return nil
			}
			continue
		}
		fenceErr := d.lead(ctx, term)
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), d.cfg.ResignTimeout)
		if err := term.Resign(rctx); err != nil {
			d.log.Info("resign after step-down failed (lease will expire on its own)", "token", term.Token(), "err", err)
		}
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		// A term that could not even be fenced (store down, or an elector whose tokens lag the store) must not
		// turn into a hot campaign/resign loop against etcd and the database.
		if fenceErr != nil && !sleepCtx(ctx, d.cfg.CampaignRetry) {
			return nil
		}
	}
}

// lead runs one leadership term until the term ends, the store fences us out, or ctx is cancelled. It returns an
// error only when the term could not be registered with the store at all.
func (d *Dispatcher) lead(parent context.Context, term election.Term) error {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Add(1)
	go func() {
		defer wg.Done()
		select {
		case <-term.Done():
			cancel(errLeadershipLost)
		case <-ctx.Done():
		}
	}()

	token := term.Token()
	// Fence first: once the store records our token, every write from an older term is rejected.
	prev, err := d.store.AdvanceFencingToken(ctx, token)
	if err != nil {
		if errors.Is(err, model.ErrStaleFencingToken) {
			d.metrics.StaleFencingRejections.Inc()
		}
		d.log.Error("could not register fencing token; abandoning term", "token", token, "err", err)
		cancel(err)
		return fmt.Errorf("fence term %d: %w", token, err)
	}
	if prev > 0 && prev < token {
		d.metrics.LeaderFailovers.Inc()
	}
	ls := &leaderState{token: token, ctx: ctx, cancel: cancel}
	d.leader.Store(ls)
	d.metrics.IsLeader.Set(1)
	d.log.Info("leadership acquired", "token", token, "prev_token", prev)
	d.emit(LeadershipEvent{NodeID: d.cfg.NodeID, Leader: true, Token: token, PrevToken: prev, At: time.Now()})

	wg.Add(1)
	go func() {
		defer wg.Done()
		d.sweepLoop(ls)
	}()

	<-ctx.Done()
	d.leader.CompareAndSwap(ls, nil)
	d.metrics.IsLeader.Set(0)
	d.wake.Broadcast()
	cause := context.Cause(ctx)
	d.log.Info("leadership ended", "token", token, "cause", cause)
	d.emit(LeadershipEvent{NodeID: d.cfg.NodeID, Leader: false, Token: token, At: time.Now(), Cause: cause})
	return nil
}

func (d *Dispatcher) emit(ev LeadershipEvent) {
	if d.cfg.OnLeadershipChange != nil {
		d.cfg.OnLeadershipChange(ev)
	}
}

// fenced inspects a store error: a stale fencing token means a newer leader exists, so this replica steps down
// at once and the error is surfaced as ErrNotLeader (still wrapping ErrStaleFencingToken).
func (d *Dispatcher) fenced(ls *leaderState, op string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, model.ErrStaleFencingToken) {
		d.metrics.StaleFencingRejections.Inc()
		d.log.Warn("store rejected stale fencing token; stepping down", "op", op, "token", ls.token, "err", err)
		ls.cancel(fmt.Errorf("fenced out during %s: %w", op, err))
		return &notLeaderError{cause: fmt.Errorf("%s: %w", op, err)}
	}
	return fmt.Errorf("%s: %w", op, err)
}

// SweepOnce runs one reaper/requeue pass with the current leadership (ErrNotLeader when not leading).
func (d *Dispatcher) SweepOnce(ctx context.Context) error {
	ls := d.leader.Load()
	if ls == nil || ls.ctx.Err() != nil {
		return &notLeaderError{cause: model.ErrNotLeader}
	}
	ctx, cancel := mergeCancel(ctx, ls.ctx)
	defer cancel()
	return d.sweep(ctx, ls)
}

func (d *Dispatcher) sweepLoop(ls *leaderState) {
	ticker := time.NewTicker(d.cfg.SweepInterval)
	defer ticker.Stop()
	lastPrune := time.Now()
	for {
		if err := d.sweep(ls.ctx, ls); err != nil && ls.ctx.Err() == nil {
			d.log.Warn("sweep failed", "err", err)
		}
		if time.Since(lastPrune) > d.cfg.WorkerGCAfter/4 {
			lastPrune = time.Now()
			if _, err := d.store.PruneWorkers(ls.ctx, ls.token, d.cfg.WorkerGCAfter); err != nil {
				_ = d.fenced(ls, "prune workers", err)
			}
		}
		select {
		case <-ls.ctx.Done():
			return
		case <-ticker.C:
		case <-d.sweepKick:
		}
	}
}

// sweep reclaims expired leases (LEASED/RUNNING → FAILED_RETRYABLE) and resolves every FAILED_RETRYABLE job:
// re-queue with full-jitter exponential backoff, or DEAD_LETTER once max_attempts is exhausted.
func (d *Dispatcher) sweep(ctx context.Context, ls *leaderState) error {
	reaped, err := d.store.ReapExpiredLeases(ctx, ls.token, d.cfg.SweepBatch)
	if err := d.fenced(ls, "reap expired leases", err); err != nil {
		return err
	}
	if len(reaped) > 0 {
		d.metrics.LeasesReaped.Add(float64(len(reaped)))
		d.log.Info("reaped expired leases", "count", len(reaped))
	}
	failed, err := d.store.ListRetryable(ctx, d.cfg.SweepBatch)
	if err != nil {
		return fmt.Errorf("list retryable: %w", err)
	}
	if len(failed) == 0 {
		return nil
	}
	rs := make([]store.Resolution, 0, len(failed))
	for _, j := range failed {
		r := store.Resolution{JobID: j.ID, ExpectedAttempts: j.Attempts}
		if j.Attempts >= j.MaxAttempts {
			r.DeadLetter = true
			r.Reason = fmt.Sprintf("exhausted %d/%d attempts; last error: %s", j.Attempts, j.MaxAttempts, j.LastError)
		} else {
			r.Delay = Backoff(j.Attempts-1, d.cfg.RetryBaseBackoff, d.cfg.RetryMaxBackoff, d.cfg.RandInt64N)
		}
		rs = append(rs, r)
	}
	res, err := d.store.ResolveRetryable(ctx, ls.token, rs)
	if err := d.fenced(ls, "resolve retryable", err); err != nil {
		return err
	}
	d.metrics.JobsRetried.Add(float64(len(res.Requeued)))
	d.metrics.JobsDLQ.Add(float64(len(res.DeadLettered)))
	if len(res.Requeued) > 0 {
		d.wake.Broadcast()
	}
	return nil
}

func (d *Dispatcher) kickSweeper() {
	select {
	case d.sweepKick <- struct{}{}:
	default:
	}
}

// BackoffCeiling returns min(maxDelay, base * 2^attempt) without overflowing.
func BackoffCeiling(attempt int, base, maxDelay time.Duration) time.Duration {
	if base <= 0 || maxDelay <= 0 {
		return 0
	}
	c := min(base, maxDelay)
	for i := 0; i < attempt; i++ {
		if c >= maxDelay/2 {
			return maxDelay
		}
		c *= 2
	}
	return c
}

// Backoff returns a full-jitter delay, uniform in [0, BackoffCeiling(attempt, base, maxDelay)].
func Backoff(attempt int, base, maxDelay time.Duration, randInt64N func(int64) int64) time.Duration {
	ceil := BackoffCeiling(max(attempt, 0), base, maxDelay)
	if ceil <= 0 {
		return 0
	}
	return time.Duration(randInt64N(int64(ceil) + 1))
}

// broadcaster wakes every waiter at once (close-and-replace channel).
type broadcaster struct {
	mu sync.Mutex
	ch chan struct{}
}

func (b *broadcaster) Wait() <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ch
}

func (b *broadcaster) Broadcast() {
	b.mu.Lock()
	defer b.mu.Unlock()
	close(b.ch)
	b.ch = make(chan struct{})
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

// mergeCancel returns a context that is cancelled when either ctx or other ends.
func mergeCancel(ctx, other context.Context) (context.Context, context.CancelFunc) {
	merged, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(other, func() { cancel(context.Cause(other)) })
	return merged, func() {
		stop()
		cancel(nil)
	}
}

type notLeaderError struct {
	cause error
	hint  string
}

func (e *notLeaderError) Error() string {
	if e.hint != "" {
		return fmt.Sprintf("not the leader (leader hint %s): %v", e.hint, e.cause)
	}
	return fmt.Sprintf("not the leader: %v", e.cause)
}

func (e *notLeaderError) Unwrap() []error    { return []error{model.ErrNotLeader, e.cause} }
func (e *notLeaderError) LeaderHint() string { return e.hint }
