// Package store defines the durable job store contract and its PostgreSQL and in-memory implementations.
//
// Every mutating method takes the caller's fencing token and verifies it atomically with the mutation: a token
// older than the newest token ever observed fails with model.ErrStaleFencingToken and changes nothing. Both
// implementations validate every status change against the model FSM.
package store

import (
	"context"
	"time"

	"github.com/imoudgil/pulse-scheduler/internal/model"
)

// Store is the durable state of the scheduler.
type Store interface {
	// AdvanceFencingToken registers a new leadership term. It returns the previously stored token and fails
	// with ErrStaleFencingToken if a newer term has already been registered.
	AdvanceFencingToken(ctx context.Context, token model.FencingToken) (model.FencingToken, error)
	// CurrentFencingToken returns the newest token observed by the store.
	CurrentFencingToken(ctx context.Context) (model.FencingToken, error)

	// CreateJob inserts a job, deduplicating by idempotency key. created is false when an identical
	// submission already existed (the existing job is returned). A different request under the same key fails
	// with ErrDuplicateIdempotencyKey; exceeding opts.MaxBacklog fails with ErrQueueFull.
	CreateJob(ctx context.Context, token model.FencingToken, spec model.JobSpec, opts CreateOptions) (job model.Job, created bool, err error)
	// GetJob returns a job by id or ErrNotFound.
	GetJob(ctx context.Context, id string) (model.Job, error)
	// CancelJob moves a non-terminal job to CANCELLED (ErrInvalidTransition for terminal jobs).
	CancelJob(ctx context.Context, token model.FencingToken, id string) (model.Job, error)
	// ListAttempts returns every attempt of a job ordered by attempt number.
	ListAttempts(ctx context.Context, jobID string) ([]model.Attempt, error)

	// RegisterWorker upserts a worker and its capacity.
	RegisterWorker(ctx context.Context, token model.FencingToken, w model.WorkerInfo) error
	// PruneWorkers deletes workers that have not heartbeated since olderThan and own no active lease.
	PruneWorkers(ctx context.Context, token model.FencingToken, olderThan time.Duration) (int, error)

	// ClaimPendingJobs atomically leases up to req.Limit available PENDING jobs to req.WorkerID, never exceeding
	// the worker's registered capacity minus its active leases (FOR UPDATE SKIP LOCKED semantics).
	ClaimPendingJobs(ctx context.Context, token model.FencingToken, req ClaimRequest) ([]model.Lease, error)
	// RenewLeases extends the unexpired leases the worker still owns (LEASED → RUNNING on first renewal) and
	// records the worker heartbeat. Attempts that are no longer owned are reported as lost.
	RenewLeases(ctx context.Context, token model.FencingToken, req RenewRequest) (RenewResult, error)
	// CompleteAttempt commits an attempt outcome. It succeeds only for the attempt that currently owns an
	// unexpired lease; replaying an already committed outcome returns Duplicate=true; anything else fails with
	// ErrLeaseExpired.
	CompleteAttempt(ctx context.Context, token model.FencingToken, c model.Completion) (CompleteResult, error)
	// ReapExpiredLeases moves up to limit jobs whose lease expired to FAILED_RETRYABLE.
	ReapExpiredLeases(ctx context.Context, token model.FencingToken, limit int) ([]model.Job, error)
	// ListRetryable returns up to limit FAILED_RETRYABLE jobs, oldest first.
	ListRetryable(ctx context.Context, limit int) ([]model.Job, error)
	// ResolveRetryable applies requeue / dead-letter decisions to FAILED_RETRYABLE jobs. A resolution whose job
	// changed since it was read (status or attempt count) is skipped.
	ResolveRetryable(ctx context.Context, token model.FencingToken, rs []Resolution) (ResolveResult, error)

	// Stats returns job counts by status.
	Stats(ctx context.Context) (Stats, error)
	// Ping checks connectivity.
	Ping(ctx context.Context) error
	// Close releases resources.
	Close()
}

// CreateOptions tunes job creation.
type CreateOptions struct {
	// MaxBacklog bounds the number of non-terminal jobs; 0 disables the bound.
	MaxBacklog int
	// DefaultMaxAttempts is used when the spec leaves MaxAttempts unset.
	DefaultMaxAttempts int
}

// ClaimRequest asks for new leases.
type ClaimRequest struct {
	WorkerID string
	Limit    int
	LeaseTTL time.Duration
}

// RenewRequest renews the leases a worker reports as active.
type RenewRequest struct {
	WorkerID   string
	AttemptIDs []string
	LeaseTTL   time.Duration
}

// RenewResult partitions the requested attempts.
type RenewResult struct {
	Renewed []string
	Lost    []string
}

// CompleteResult describes the effect of CompleteAttempt.
type CompleteResult struct {
	Job       model.Job
	Duplicate bool
}

// Resolution is a dispatcher decision for one FAILED_RETRYABLE job.
type Resolution struct {
	JobID            string
	ExpectedAttempts int
	DeadLetter       bool
	Delay            time.Duration
	Reason           string
}

// ResolveResult counts the applied resolutions.
type ResolveResult struct {
	Requeued     []string
	DeadLettered []string
}

// Stats is a snapshot of job counts.
type Stats struct {
	ByStatus map[model.JobStatus]int
}

// Backlog returns the number of non-terminal jobs.
func (s Stats) Backlog() int {
	n := 0
	for st, c := range s.ByStatus {
		if !st.IsTerminal() {
			n += c
		}
	}
	return n
}

// Total returns the number of jobs.
func (s Stats) Total() int {
	n := 0
	for _, c := range s.ByStatus {
		n += c
	}
	return n
}

// DefaultMaxAttempts applies when neither the spec nor CreateOptions set one.
const DefaultMaxAttempts = 5

func normalizeSpec(spec model.JobSpec, opts CreateOptions) (model.JobSpec, error) {
	if spec.IdempotencyKey == "" {
		return spec, wrapArg("idempotency_key is required")
	}
	if spec.Type == "" {
		return spec, wrapArg("type is required")
	}
	if spec.MaxAttempts < 0 || spec.Timeout < 0 || spec.Delay < 0 {
		return spec, wrapArg("max_attempts, timeout and delay must be non-negative")
	}
	if spec.MaxAttempts == 0 {
		spec.MaxAttempts = opts.DefaultMaxAttempts
		if spec.MaxAttempts <= 0 {
			spec.MaxAttempts = DefaultMaxAttempts
		}
	}
	return spec, nil
}

func validateCompletion(c model.Completion) error {
	if c.AttemptID == "" || c.JobID == "" || c.WorkerID == "" {
		return wrapArg("attempt_id, job_id and worker_id are required")
	}
	if !c.Outcome.Valid() {
		return wrapArg("unknown outcome " + string(c.Outcome))
	}
	return nil
}

type argError string

func (e argError) Error() string { return string(e) }
func (e argError) Unwrap() error { return model.ErrInvalidArgument }

func wrapArg(msg string) error { return argError("invalid argument: " + msg) }
