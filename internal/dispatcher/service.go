package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/imoudgil/pulse-scheduler/internal/model"
	"github.com/imoudgil/pulse-scheduler/internal/store"
	"github.com/imoudgil/pulse-scheduler/internal/telemetry"
	"github.com/imoudgil/pulse-scheduler/pkg/api"
)

var _ api.SchedulerService = (*Dispatcher)(nil)

// leaderCtx returns the current term and a request context that is also cancelled when the term ends.
func (d *Dispatcher) leaderCtx(ctx context.Context) (*leaderState, context.Context, context.CancelFunc, error) {
	ls := d.leader.Load()
	if ls == nil || ls.ctx.Err() != nil {
		return nil, nil, nil, d.notLeader(ctx)
	}
	lctx, cancel := mergeCancel(ctx, ls.ctx)
	return ls, lctx, cancel, nil
}

func (d *Dispatcher) notLeader(ctx context.Context) error {
	e := &notLeaderError{cause: model.ErrNotLeader}
	hctx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	if li, err := d.elector.Leader(hctx); err == nil && li.NodeID != d.cfg.NodeID {
		e.hint = li.Addr
	}
	return e
}

// leadershipEnded converts a cancellation caused by step-down into ErrNotLeader so clients fail over.
func (d *Dispatcher) leadershipEnded(reqCtx context.Context, ls *leaderState, err error) error {
	if err != nil && reqCtx.Err() == nil && ls.ctx.Err() != nil {
		return &notLeaderError{cause: fmt.Errorf("leadership ended mid-request: %w", context.Cause(ls.ctx))}
	}
	return err
}

// SubmitJob implements api.SchedulerService.
func (d *Dispatcher) SubmitJob(ctx context.Context, req *api.SubmitJobRequest) (resp *api.SubmitJobResponse, err error) {
	ctx, span := telemetry.StartSpan(ctx, "SchedulerService/SubmitJob", attribute.String("pulse.idempotency_key", req.IdempotencyKey))
	defer func() { telemetry.EndSpan(span, err) }()
	if req.IdempotencyKey == "" || req.Type == "" {
		return nil, fmt.Errorf("%w: idempotency_key and type are required", model.ErrInvalidArgument)
	}
	ls, lctx, done, err := d.leaderCtx(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	spec := model.JobSpec{
		IdempotencyKey: req.IdempotencyKey, Type: req.Type, Payload: req.Payload, MaxAttempts: int(req.MaxAttempts),
		Timeout: time.Duration(req.TimeoutMs) * time.Millisecond, Delay: time.Duration(req.DelayMs) * time.Millisecond,
	}
	job, created, err := d.store.CreateJob(lctx, ls.token, spec,
		store.CreateOptions{MaxBacklog: d.cfg.MaxBacklog, DefaultMaxAttempts: d.cfg.DefaultMaxAttempts})
	if err := d.fenced(ls, "create job", err); err != nil {
		return nil, d.leadershipEnded(ctx, ls, err)
	}
	if created {
		d.metrics.JobsSubmitted.Inc()
		d.wake.Broadcast()
	}
	return &api.SubmitJobResponse{Job: JobToAPI(job), Created: created}, nil
}

// GetJob implements api.SchedulerService. Reads are served by every replica.
func (d *Dispatcher) GetJob(ctx context.Context, req *api.GetJobRequest) (*api.GetJobResponse, error) {
	job, err := d.store.GetJob(ctx, req.JobID)
	if err != nil {
		return nil, err
	}
	return &api.GetJobResponse{Job: JobToAPI(job)}, nil
}

// CancelJob implements api.SchedulerService.
func (d *Dispatcher) CancelJob(ctx context.Context, req *api.CancelJobRequest) (*api.CancelJobResponse, error) {
	ls, lctx, done, err := d.leaderCtx(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	job, err := d.store.CancelJob(lctx, ls.token, req.JobID)
	if err := d.fenced(ls, "cancel job", err); err != nil {
		return nil, d.leadershipEnded(ctx, ls, err)
	}
	return &api.CancelJobResponse{Job: JobToAPI(job)}, nil
}

// RegisterWorker implements api.SchedulerService.
func (d *Dispatcher) RegisterWorker(ctx context.Context, req *api.RegisterWorkerRequest) (*api.RegisterWorkerResponse, error) {
	ls, lctx, done, err := d.leaderCtx(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	err = d.store.RegisterWorker(lctx, ls.token, model.WorkerInfo{ID: req.WorkerID, Addr: req.Addr, Capacity: int(req.Capacity)})
	if err := d.fenced(ls, "register worker", err); err != nil {
		return nil, d.leadershipEnded(ctx, ls, err)
	}
	return &api.RegisterWorkerResponse{
		LeaseTTLMs:          d.cfg.LeaseTTL.Milliseconds(),
		HeartbeatIntervalMs: d.cfg.HeartbeatInterval.Milliseconds(),
		FencingToken:        int64(ls.token),
	}, nil
}

// Heartbeat implements api.SchedulerService.
func (d *Dispatcher) Heartbeat(ctx context.Context, req *api.HeartbeatRequest) (*api.HeartbeatResponse, error) {
	ls, lctx, done, err := d.leaderCtx(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	res, err := d.store.RenewLeases(lctx, ls.token, store.RenewRequest{WorkerID: req.WorkerID, AttemptIDs: req.ActiveAttemptIDs, LeaseTTL: d.cfg.LeaseTTL})
	if err := d.fenced(ls, "renew leases", err); err != nil {
		return nil, d.leadershipEnded(ctx, ls, err)
	}
	return &api.HeartbeatResponse{RenewedAttemptIDs: res.Renewed, LostAttemptIDs: res.Lost, LeaseTTLMs: d.cfg.LeaseTTL.Milliseconds()}, nil
}

// PollAssignments implements api.SchedulerService. It long-polls for up to wait_ms (capped by MaxPollWait),
// leasing at most max_assignments jobs and never more than the worker's free registered capacity.
func (d *Dispatcher) PollAssignments(ctx context.Context, req *api.PollAssignmentsRequest) (resp *api.PollAssignmentsResponse, err error) {
	if req.WorkerID == "" {
		return nil, fmt.Errorf("%w: worker_id is required", model.ErrInvalidArgument)
	}
	ls, lctx, done, err := d.leaderCtx(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	resp = &api.PollAssignmentsResponse{}
	if req.MaxAssignments <= 0 {
		return resp, nil
	}
	// Worker-supplied limits (registered capacity, max_assignments) are untrusted: bound the response size.
	limit := min(int(req.MaxAssignments), d.cfg.MaxAssignmentsPerPoll)
	wait := min(max(time.Duration(req.WaitMs)*time.Millisecond, 0), d.cfg.MaxPollWait)
	deadline := time.NewTimer(wait)
	defer deadline.Stop()
	recheck := time.NewTicker(d.cfg.PollRecheck)
	defer recheck.Stop()
	for {
		wake := d.wake.Wait() // subscribe before claiming so a concurrent submit cannot be missed
		leases, err := d.store.ClaimPendingJobs(lctx, ls.token, store.ClaimRequest{
			WorkerID: req.WorkerID, Limit: limit, LeaseTTL: d.cfg.LeaseTTL,
		})
		if err := d.fenced(ls, "claim pending jobs", err); err != nil {
			return nil, d.leadershipEnded(ctx, ls, err)
		}
		if len(leases) > 0 && ctx.Err() != nil {
			// The poller went away while the claim committed: nobody will run these leases. Hand them back now
			// instead of letting them sit until lease expiry.
			d.releaseOrphaned(ctx, ls, leases)
			return nil, ctx.Err()
		}
		if len(leases) > 0 {
			now := time.Now()
			for _, l := range leases {
				d.metrics.DispatchLatency.Observe(max(now.Sub(l.AvailableAt), 0).Seconds())
				resp.Assignments = append(resp.Assignments, LeaseToAPI(l))
			}
			return resp, nil
		}
		select {
		case <-wake:
		case <-recheck.C:
		case <-deadline.C:
			return resp, nil
		case <-lctx.Done():
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, d.leadershipEnded(ctx, ls, lctx.Err())
		}
	}
}

func (d *Dispatcher) releaseOrphaned(ctx context.Context, ls *leaderState, leases []model.Lease) {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	for _, l := range leases {
		_, err := d.store.CompleteAttempt(rctx, ls.token, model.Completion{
			AttemptID: l.AttemptID, JobID: l.JobID, WorkerID: l.WorkerID, Outcome: model.OutcomeReleased,
			Error: "poller disconnected before receiving the lease",
		})
		if err = d.fenced(ls, "release orphaned lease", err); err != nil {
			d.log.Warn("could not release orphaned lease; it will expire", "job_id", l.JobID, "err", err)
		}
	}
	d.wake.Broadcast()
}

// AckResult implements api.SchedulerService.
func (d *Dispatcher) AckResult(ctx context.Context, req *api.AckResultRequest) (resp *api.AckResultResponse, err error) {
	ctx, span := telemetry.StartSpan(ctx, "SchedulerService/AckResult",
		attribute.String("pulse.job_id", req.JobID), attribute.String("pulse.attempt_id", req.AttemptID))
	defer func() { telemetry.EndSpan(span, err) }()
	outcome, err := outcomeFromAPI(req.Outcome)
	if err != nil {
		return nil, err
	}
	ls, lctx, done, err := d.leaderCtx(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	res, err := d.store.CompleteAttempt(lctx, ls.token, model.Completion{
		AttemptID: req.AttemptID, JobID: req.JobID, WorkerID: req.WorkerID, Outcome: outcome,
		Result: req.Result, Error: req.Error, Retryable: req.Retryable,
	})
	if err := d.fenced(ls, "complete attempt", err); err != nil {
		return nil, d.leadershipEnded(ctx, ls, err)
	}
	if !res.Duplicate {
		switch res.Job.Status {
		case model.StatusSucceeded:
			d.metrics.JobsSucceeded.Inc()
		case model.StatusDeadLetter:
			d.metrics.JobsDLQ.Inc()
		case model.StatusFailedRetryable:
			d.kickSweeper()
		case model.StatusPending:
			d.wake.Broadcast()
		}
	}
	return &api.AckResultResponse{JobStatus: api.JobStatus(res.Job.Status), Duplicate: res.Duplicate}, nil
}

func outcomeFromAPI(o api.AttemptOutcome) (model.Outcome, error) {
	switch o {
	case api.OutcomeSucceeded:
		return model.OutcomeSucceeded, nil
	case api.OutcomeFailed:
		return model.OutcomeFailed, nil
	case api.OutcomeReleased:
		return model.OutcomeReleased, nil
	}
	return "", fmt.Errorf("%w: unknown outcome %q", model.ErrInvalidArgument, o)
}

// JobToAPI converts a model job to its wire form.
func JobToAPI(j model.Job) *api.Job {
	out := &api.Job{
		ID: j.ID, IdempotencyKey: j.IdempotencyKey, Type: j.Type, Payload: j.Payload, Status: api.JobStatus(j.Status),
		Attempts: int32(j.Attempts), MaxAttempts: int32(j.MaxAttempts), TimeoutMs: j.Timeout.Milliseconds(),
		AvailableAt: j.AvailableAt, CreatedAt: j.CreatedAt, UpdatedAt: j.UpdatedAt, LeaseOwner: j.LeaseOwner,
		CurrentAttemptID: j.CurrentAttemptID, FencingToken: int64(j.FencingToken), Result: j.Result, LastError: j.LastError,
	}
	if !j.FinishedAt.IsZero() {
		t := j.FinishedAt
		out.FinishedAt = &t
	}
	if !j.LeaseExpiresAt.IsZero() {
		t := j.LeaseExpiresAt
		out.LeaseExpiresAt = &t
	}
	return out
}

// LeaseToAPI converts a lease to a wire assignment.
func LeaseToAPI(l model.Lease) api.Assignment {
	return api.Assignment{
		AttemptID: l.AttemptID, JobID: l.JobID, Type: l.Type, Payload: l.Payload, AttemptNo: int32(l.AttemptNo),
		TimeoutMs: l.Timeout.Milliseconds(), LeaseExpiresAt: l.ExpiresAt, FencingToken: int64(l.FencingToken),
	}
}

// IsNotLeader reports whether err means "retry on another replica".
func IsNotLeader(err error) bool { return errors.Is(err, model.ErrNotLeader) }
