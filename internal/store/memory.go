package store

import (
	"bytes"
	"container/heap"
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/imoudgil/pulse-scheduler/internal/model"
)

// Memory is a concurrency-safe in-memory Store. A single mutex makes every method a serialisable transaction,
// and it enforces exactly the same invariants as the PostgreSQL schema: fencing, FSM edges, idempotency, lease
// ownership, per-worker capacity and one final commit per job. It is the store used by the -race test suites.
type Memory struct {
	mu  sync.Mutex
	now func() time.Time

	fence        model.FencingToken
	jobs         map[string]*jobRec
	byKey        map[string]string
	attempts     map[string]*model.Attempt
	jobAttempts  map[string][]string
	pending      pendingHeap
	seq          uint64
	leased       map[string]struct{}
	retryable    map[string]struct{}
	workers      map[string]*model.WorkerInfo
	workerActive map[string]int
	counts       map[model.JobStatus]int
	commits      map[string]int
}

type jobRec struct {
	job     model.Job
	version uint64
}

// MemoryOption configures a Memory store.
type MemoryOption func(*Memory)

// WithClock overrides the store clock (the store is the single source of time for leases, like Postgres now()).
func WithClock(now func() time.Time) MemoryOption { return func(m *Memory) { m.now = now } }

// NewMemory returns an empty in-memory store.
func NewMemory(opts ...MemoryOption) *Memory {
	m := &Memory{
		now:          time.Now,
		jobs:         make(map[string]*jobRec),
		byKey:        make(map[string]string),
		attempts:     make(map[string]*model.Attempt),
		jobAttempts:  make(map[string][]string),
		leased:       make(map[string]struct{}),
		retryable:    make(map[string]struct{}),
		workers:      make(map[string]*model.WorkerInfo),
		workerActive: make(map[string]int),
		counts:       make(map[model.JobStatus]int),
		commits:      make(map[string]int),
	}
	for _, o := range opts {
		o(m)
	}
	return m
}

var _ Store = (*Memory)(nil)

// fenceLocked is the in-memory equivalent of pulse_fence(): verify-and-advance under the store lock.
func (m *Memory) fenceLocked(token model.FencingToken) error {
	if token < m.fence {
		return fmt.Errorf("%w: token %d < current %d", model.ErrStaleFencingToken, token, m.fence)
	}
	m.fence = token
	return nil
}

// AdvanceFencingToken implements Store.
func (m *Memory) AdvanceFencingToken(ctx context.Context, token model.FencingToken) (model.FencingToken, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	prev := m.fence
	if err := m.fenceLocked(token); err != nil {
		return prev, err
	}
	return prev, nil
}

// CurrentFencingToken implements Store.
func (m *Memory) CurrentFencingToken(ctx context.Context) (model.FencingToken, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fence, nil
}

// CreateJob implements Store.
func (m *Memory) CreateJob(ctx context.Context, token model.FencingToken, spec model.JobSpec, opts CreateOptions) (model.Job, bool, error) {
	spec, err := normalizeSpec(spec, opts)
	if err != nil {
		return model.Job{}, false, err
	}
	if err := ctx.Err(); err != nil {
		return model.Job{}, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fenceLocked(token); err != nil {
		return model.Job{}, false, err
	}
	if id, ok := m.byKey[spec.IdempotencyKey]; ok {
		existing := m.jobs[id].job
		if !spec.SameRequest(existing) {
			return model.Job{}, false, fmt.Errorf("key %q: %w", spec.IdempotencyKey, model.ErrDuplicateIdempotencyKey)
		}
		return existing.Clone(), false, nil
	}
	if opts.MaxBacklog > 0 {
		if backlog := m.backlogLocked(); backlog >= opts.MaxBacklog {
			return model.Job{}, false, fmt.Errorf("%w: backlog %d >= %d", model.ErrQueueFull, backlog, opts.MaxBacklog)
		}
	}
	now := m.now()
	rec := &jobRec{job: model.Job{
		ID:             model.NewID(),
		IdempotencyKey: spec.IdempotencyKey,
		Type:           spec.Type,
		Payload:        bytes.Clone(spec.Payload),
		Status:         model.StatusPending,
		MaxAttempts:    spec.MaxAttempts,
		Timeout:        spec.Timeout,
		AvailableAt:    now.Add(spec.Delay),
		CreatedAt:      now,
		UpdatedAt:      now,
		FencingToken:   token,
	}, version: 1}
	m.jobs[rec.job.ID] = rec
	m.byKey[spec.IdempotencyKey] = rec.job.ID
	m.counts[model.StatusPending]++
	m.pushPendingLocked(rec)
	return rec.job.Clone(), true, nil
}

func (m *Memory) backlogLocked() int {
	n := 0
	for st, c := range m.counts {
		if !st.IsTerminal() {
			n += c
		}
	}
	return n
}

// GetJob implements Store.
func (m *Memory) GetJob(ctx context.Context, id string) (model.Job, error) {
	if err := ctx.Err(); err != nil {
		return model.Job{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.jobs[id]
	if !ok {
		return model.Job{}, fmt.Errorf("job %s: %w", id, model.ErrNotFound)
	}
	return rec.job.Clone(), nil
}

// CancelJob implements Store.
func (m *Memory) CancelJob(ctx context.Context, token model.FencingToken, id string) (model.Job, error) {
	if err := ctx.Err(); err != nil {
		return model.Job{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fenceLocked(token); err != nil {
		return model.Job{}, err
	}
	rec, ok := m.jobs[id]
	if !ok {
		return model.Job{}, fmt.Errorf("job %s: %w", id, model.ErrNotFound)
	}
	if err := model.ValidateTransition(rec.job.Status, model.StatusCancelled); err != nil {
		return model.Job{}, fmt.Errorf("cancel job %s: %w", id, err)
	}
	now := m.now()
	if rec.job.Status.IsLeased() {
		if a := m.attempts[rec.job.CurrentAttemptID]; a != nil {
			a.Status, a.FinishedAt, a.Error = model.AttemptCancelled, now, "job cancelled"
		}
	}
	m.transitionLocked(rec, model.StatusCancelled, now)
	rec.job.LastError = "cancelled"
	return rec.job.Clone(), nil
}

// ListAttempts implements Store.
func (m *Memory) ListAttempts(ctx context.Context, jobID string) ([]model.Attempt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.jobs[jobID]; !ok {
		return nil, fmt.Errorf("job %s: %w", jobID, model.ErrNotFound)
	}
	ids := m.jobAttempts[jobID]
	out := make([]model.Attempt, 0, len(ids))
	for _, id := range ids {
		out = append(out, *m.attempts[id])
	}
	return out, nil
}

// RegisterWorker implements Store.
func (m *Memory) RegisterWorker(ctx context.Context, token model.FencingToken, w model.WorkerInfo) error {
	if w.ID == "" || w.Capacity <= 0 {
		return wrapArg("worker id and positive capacity are required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fenceLocked(token); err != nil {
		return err
	}
	now := m.now()
	if existing, ok := m.workers[w.ID]; ok {
		existing.Addr, existing.Capacity, existing.LastHeartbeat = w.Addr, w.Capacity, now
		return nil
	}
	m.workers[w.ID] = &model.WorkerInfo{ID: w.ID, Addr: w.Addr, Capacity: w.Capacity, RegisteredAt: now, LastHeartbeat: now}
	return nil
}

// PruneWorkers implements Store.
func (m *Memory) PruneWorkers(ctx context.Context, token model.FencingToken, olderThan time.Duration) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fenceLocked(token); err != nil {
		return 0, err
	}
	cutoff := m.now().Add(-olderThan)
	n := 0
	for id, w := range m.workers {
		if w.LastHeartbeat.Before(cutoff) && m.workerActive[id] == 0 {
			delete(m.workers, id)
			n++
		}
	}
	return n, nil
}

// ClaimPendingJobs implements Store.
func (m *Memory) ClaimPendingJobs(ctx context.Context, token model.FencingToken, req ClaimRequest) ([]model.Lease, error) {
	if req.WorkerID == "" || req.LeaseTTL <= 0 {
		return nil, wrapArg("worker id and positive lease ttl are required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fenceLocked(token); err != nil {
		return nil, err
	}
	w, ok := m.workers[req.WorkerID]
	if !ok {
		return nil, fmt.Errorf("worker %s: %w", req.WorkerID, model.ErrUnknownWorker)
	}
	limit := min(req.Limit, w.Capacity-m.workerActive[req.WorkerID])
	if limit <= 0 {
		return nil, nil
	}
	now := m.now()
	out := make([]model.Lease, 0, limit)
	for len(out) < limit && m.pending.Len() > 0 {
		top := m.pending[0]
		rec, ok := m.jobs[top.id]
		if !ok || rec.job.Status != model.StatusPending || rec.version != top.version {
			heap.Pop(&m.pending) // stale entry: the job left PENDING since it was queued
			continue
		}
		if top.at.After(now) {
			break
		}
		heap.Pop(&m.pending)
		m.transitionLocked(rec, model.StatusLeased, now)
		rec.job.Attempts++
		rec.job.CurrentAttemptID = model.NewID()
		rec.job.LeaseOwner = req.WorkerID
		rec.job.LeaseExpiresAt = now.Add(req.LeaseTTL)
		rec.job.FencingToken = token
		m.leased[rec.job.ID] = struct{}{}
		m.workerActive[req.WorkerID]++
		a := &model.Attempt{
			ID: rec.job.CurrentAttemptID, JobID: rec.job.ID, Number: rec.job.Attempts, WorkerID: req.WorkerID,
			FencingToken: token, Status: model.AttemptLeased, StartedAt: now, LeaseExpiresAt: rec.job.LeaseExpiresAt,
		}
		m.attempts[a.ID] = a
		m.jobAttempts[rec.job.ID] = append(m.jobAttempts[rec.job.ID], a.ID)
		out = append(out, model.Lease{
			AttemptID: a.ID, JobID: rec.job.ID, WorkerID: req.WorkerID, AttemptNo: a.Number,
			Type: rec.job.Type, Payload: bytes.Clone(rec.job.Payload), Timeout: rec.job.Timeout,
			ExpiresAt: rec.job.LeaseExpiresAt, AvailableAt: rec.job.AvailableAt, FencingToken: token,
		})
	}
	return out, nil
}

// RenewLeases implements Store.
func (m *Memory) RenewLeases(ctx context.Context, token model.FencingToken, req RenewRequest) (RenewResult, error) {
	if req.WorkerID == "" || req.LeaseTTL <= 0 {
		return RenewResult{}, wrapArg("worker id and positive lease ttl are required")
	}
	if err := ctx.Err(); err != nil {
		return RenewResult{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fenceLocked(token); err != nil {
		return RenewResult{}, err
	}
	w, ok := m.workers[req.WorkerID]
	if !ok {
		return RenewResult{}, fmt.Errorf("worker %s: %w", req.WorkerID, model.ErrUnknownWorker)
	}
	now := m.now()
	w.LastHeartbeat = now
	var res RenewResult
	for _, aid := range req.AttemptIDs {
		a, rec := m.ownedLocked(aid, req.WorkerID)
		if a == nil || now.After(rec.job.LeaseExpiresAt) {
			res.Lost = append(res.Lost, aid)
			continue
		}
		if rec.job.Status == model.StatusLeased {
			m.transitionLocked(rec, model.StatusRunning, now)
			a.Status = model.AttemptRunning
		}
		rec.job.LeaseExpiresAt = now.Add(req.LeaseTTL)
		a.LeaseExpiresAt = rec.job.LeaseExpiresAt
		res.Renewed = append(res.Renewed, aid)
	}
	return res, nil
}

// ownedLocked returns the attempt and job iff the attempt is the job's current attempt, the job is leased and the
// lease belongs to workerID.
func (m *Memory) ownedLocked(attemptID, workerID string) (*model.Attempt, *jobRec) {
	a, ok := m.attempts[attemptID]
	if !ok {
		return nil, nil
	}
	rec := m.jobs[a.JobID]
	if rec.job.CurrentAttemptID != attemptID || !rec.job.Status.IsLeased() || rec.job.LeaseOwner != workerID {
		return nil, nil
	}
	return a, rec
}

// CompleteAttempt implements Store.
func (m *Memory) CompleteAttempt(ctx context.Context, token model.FencingToken, c model.Completion) (CompleteResult, error) {
	if err := validateCompletion(c); err != nil {
		return CompleteResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return CompleteResult{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fenceLocked(token); err != nil {
		return CompleteResult{}, err
	}
	a, ok := m.attempts[c.AttemptID]
	if !ok {
		return CompleteResult{}, fmt.Errorf("attempt %s: unknown attempt: %w", c.AttemptID, model.ErrLeaseExpired)
	}
	if a.JobID != c.JobID {
		return CompleteResult{}, wrapArg(fmt.Sprintf("attempt %s belongs to job %s, not %s", a.ID, a.JobID, c.JobID))
	}
	rec := m.jobs[a.JobID]
	if owned, _ := m.ownedLocked(c.AttemptID, c.WorkerID); owned == nil {
		if a.Status.IsFinal() && a.Status == c.Outcome.AttemptStatus() && a.WorkerID == c.WorkerID {
			return CompleteResult{Job: rec.job.Clone(), Duplicate: true}, nil
		}
		return CompleteResult{}, fmt.Errorf("attempt %s (status %s) of job %s (status %s, current attempt %s): %w",
			a.ID, a.Status, rec.job.ID, rec.job.Status, rec.job.CurrentAttemptID, model.ErrLeaseExpired)
	}
	now := m.now()
	if now.After(rec.job.LeaseExpiresAt) {
		return CompleteResult{}, fmt.Errorf("attempt %s: lease expired at %s: %w",
			a.ID, rec.job.LeaseExpiresAt.Format(time.RFC3339Nano), model.ErrLeaseExpired)
	}
	hops := completionHops(rec.job.Status, c)
	if err := model.ValidatePath(rec.job.Status, hops...); err != nil {
		return CompleteResult{}, fmt.Errorf("complete attempt %s: %w", a.ID, err)
	}
	for _, h := range hops {
		if h == model.StatusPending {
			rec.job.AvailableAt = now
		}
		m.transitionLocked(rec, h, now)
	}
	a.Status, a.FinishedAt, a.Error = c.Outcome.AttemptStatus(), now, c.Error
	switch c.Outcome {
	case model.OutcomeSucceeded:
		rec.job.Result, rec.job.LastError = bytes.Clone(c.Result), ""
	case model.OutcomeFailed:
		rec.job.LastError = c.Error
	case model.OutcomeReleased:
		rec.job.LastError = "lease released: " + c.Error
	}
	return CompleteResult{Job: rec.job.Clone()}, nil
}

// completionHops returns the FSM path an outcome takes from a leased state. Every hop is validated individually.
func completionHops(from model.JobStatus, c model.Completion) []model.JobStatus {
	switch c.Outcome {
	case model.OutcomeSucceeded:
		if from == model.StatusLeased {
			return []model.JobStatus{model.StatusRunning, model.StatusSucceeded}
		}
		return []model.JobStatus{model.StatusSucceeded}
	case model.OutcomeFailed:
		if !c.Retryable {
			return []model.JobStatus{model.StatusFailedRetryable, model.StatusDeadLetter}
		}
		return []model.JobStatus{model.StatusFailedRetryable}
	case model.OutcomeReleased:
		return []model.JobStatus{model.StatusFailedRetryable, model.StatusPending}
	}
	return nil
}

// ReapExpiredLeases implements Store.
func (m *Memory) ReapExpiredLeases(ctx context.Context, token model.FencingToken, limit int) ([]model.Job, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fenceLocked(token); err != nil {
		return nil, err
	}
	now := m.now()
	var expired []*jobRec
	for id := range m.leased {
		if rec := m.jobs[id]; now.After(rec.job.LeaseExpiresAt) {
			expired = append(expired, rec)
		}
	}
	sort.Slice(expired, func(i, j int) bool {
		return expired[i].job.LeaseExpiresAt.Before(expired[j].job.LeaseExpiresAt)
	})
	if limit > 0 && len(expired) > limit {
		expired = expired[:limit]
	}
	out := make([]model.Job, 0, len(expired))
	for _, rec := range expired {
		owner := rec.job.LeaseOwner
		if a := m.attempts[rec.job.CurrentAttemptID]; a != nil {
			a.Status, a.FinishedAt, a.Error = model.AttemptExpired, now, "lease expired"
		}
		m.transitionLocked(rec, model.StatusFailedRetryable, now)
		rec.job.LastError = "lease expired (worker " + owner + ")"
		out = append(out, rec.job.Clone())
	}
	return out, nil
}

// ListRetryable implements Store.
func (m *Memory) ListRetryable(ctx context.Context, limit int) ([]model.Job, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]model.Job, 0, len(m.retryable))
	for id := range m.retryable {
		out = append(out, m.jobs[id].job.Clone())
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].UpdatedAt.Equal(out[j].UpdatedAt) {
			return out[i].UpdatedAt.Before(out[j].UpdatedAt)
		}
		return out[i].ID < out[j].ID
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// ResolveRetryable implements Store.
func (m *Memory) ResolveRetryable(ctx context.Context, token model.FencingToken, rs []Resolution) (ResolveResult, error) {
	if err := ctx.Err(); err != nil {
		return ResolveResult{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.fenceLocked(token); err != nil {
		return ResolveResult{}, err
	}
	now := m.now()
	var res ResolveResult
	for _, r := range rs {
		rec, ok := m.jobs[r.JobID]
		if !ok || rec.job.Status != model.StatusFailedRetryable || rec.job.Attempts != r.ExpectedAttempts {
			continue
		}
		if r.DeadLetter {
			m.transitionLocked(rec, model.StatusDeadLetter, now)
			if r.Reason != "" {
				rec.job.LastError = r.Reason
			}
			res.DeadLettered = append(res.DeadLettered, r.JobID)
			continue
		}
		rec.job.AvailableAt = now.Add(max(r.Delay, 0))
		m.transitionLocked(rec, model.StatusPending, now)
		res.Requeued = append(res.Requeued, r.JobID)
	}
	return res, nil
}

// Stats implements Store.
func (m *Memory) Stats(ctx context.Context) (Stats, error) {
	if err := ctx.Err(); err != nil {
		return Stats{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	s := Stats{ByStatus: make(map[model.JobStatus]int, len(m.counts))}
	for st, c := range m.counts {
		if c != 0 {
			s.ByStatus[st] = c
		}
	}
	return s, nil
}

// Ping implements Store.
func (m *Memory) Ping(ctx context.Context) error { return ctx.Err() }

// Close implements Store.
func (m *Memory) Close() {}

// transitionLocked is the only place job status changes. It validates the FSM edge and maintains every
// secondary index (pending heap, lease set, retry set, per-worker capacity, status counts, terminal commits).
// Callers validate the full path first, so a failure here is a programming error.
func (m *Memory) transitionLocked(rec *jobRec, to model.JobStatus, now time.Time) {
	from := rec.job.Status
	if err := model.ValidateTransition(from, to); err != nil {
		panic(fmt.Sprintf("store invariant violated for job %s: %v", rec.job.ID, err))
	}
	id := rec.job.ID
	if from.IsLeased() && !to.IsLeased() {
		delete(m.leased, id)
		if owner := rec.job.LeaseOwner; owner != "" {
			if m.workerActive[owner]--; m.workerActive[owner] <= 0 {
				delete(m.workerActive, owner)
			}
		}
		rec.job.LeaseOwner, rec.job.LeaseExpiresAt = "", time.Time{}
	}
	if from == model.StatusFailedRetryable {
		delete(m.retryable, id)
	}
	m.counts[from]--
	m.counts[to]++
	rec.job.Status, rec.job.UpdatedAt = to, now
	switch to {
	case model.StatusPending:
		rec.version++
		m.pushPendingLocked(rec)
	case model.StatusFailedRetryable:
		m.retryable[id] = struct{}{}
	}
	if to.IsTerminal() {
		rec.job.FinishedAt = now
		m.commits[id]++
	}
}

func (m *Memory) pushPendingLocked(rec *jobRec) {
	m.seq++
	heap.Push(&m.pending, pendingItem{at: rec.job.AvailableAt, seq: m.seq, id: rec.job.ID, version: rec.version})
}

// TerminalCommits returns, per job, how many times it entered a terminal state. Exactly-once commit means every
// value is 1. Audit helper for tests and the chaos harness.
func (m *Memory) TerminalCommits() map[string]int {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]int, len(m.commits))
	for k, v := range m.commits {
		out[k] = v
	}
	return out
}

// Snapshot is a deep copy of the store contents used to prove zombie writes caused no corruption.
type Snapshot struct {
	Fence    model.FencingToken
	Jobs     map[string]model.Job
	Attempts map[string]model.Attempt
}

// Snapshot returns a deep copy of the store.
func (m *Memory) Snapshot() Snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := Snapshot{Fence: m.fence, Jobs: make(map[string]model.Job, len(m.jobs)), Attempts: make(map[string]model.Attempt, len(m.attempts))}
	for id, rec := range m.jobs {
		s.Jobs[id] = rec.job.Clone()
	}
	for id, a := range m.attempts {
		s.Attempts[id] = *a
	}
	return s
}

// AllJobs returns a copy of every job.
func (m *Memory) AllJobs() []model.Job {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]model.Job, 0, len(m.jobs))
	for _, rec := range m.jobs {
		out = append(out, rec.job.Clone())
	}
	return out
}

type pendingItem struct {
	at      time.Time
	seq     uint64
	id      string
	version uint64
}

// pendingHeap orders PENDING jobs by availability (FIFO within equal times), mirroring
// ORDER BY available_at in the SQL claim query. Entries are invalidated lazily via jobRec.version.
type pendingHeap []pendingItem

func (h pendingHeap) Len() int { return len(h) }
func (h pendingHeap) Less(i, j int) bool {
	if !h[i].at.Equal(h[j].at) {
		return h[i].at.Before(h[j].at)
	}
	return h[i].seq < h[j].seq
}
func (h pendingHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *pendingHeap) Push(x any)   { *h = append(*h, x.(pendingItem)) }
func (h *pendingHeap) Pop() any {
	old := *h
	n := len(old)
	it := old[n-1]
	*h = old[:n-1]
	return it
}
