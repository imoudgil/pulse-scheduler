package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/imoudgil/pulse-scheduler/internal/model"
	"github.com/imoudgil/pulse-scheduler/migrations"
)

// Postgres is the production Store backed by PostgreSQL 16 through pgx/v5.
//
// Every mutating method runs in one transaction that starts with SELECT pulse_fence($token): the fencing token
// is verified (and advanced for a new term) atomically with the mutation, so a deposed leader can never commit.
// Lock order is fencing_state → workers → jobs → job_attempts in every transaction to rule out deadlocks.
type Postgres struct {
	pool *pgxpool.Pool
}

var _ Store = (*Postgres)(nil)

// NewPostgres connects to dsn and verifies connectivity.
func NewPostgres(ctx context.Context, dsn string) (*Postgres, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse postgres dsn: %w", err)
	}
	return NewPostgresFromConfig(ctx, cfg)
}

// sessionDefaults bound how long a frozen or partitioned process can hold row locks. A paused zombie leader
// that is idle inside a transaction (holding FOR SHARE on fencing_state) would otherwise block the new leader's
// fence forever; Postgres terminates such sessions after idle_in_transaction_session_timeout.
var sessionDefaults = map[string]string{
	"idle_in_transaction_session_timeout": "5000",
	"statement_timeout":                   "30000",
}

// NewPostgresFromConfig connects with an explicit pool configuration.
func NewPostgresFromConfig(ctx context.Context, cfg *pgxpool.Config) (*Postgres, error) {
	for k, v := range sessionDefaults {
		if _, ok := cfg.ConnConfig.RuntimeParams[k]; !ok {
			cfg.ConnConfig.RuntimeParams[k] = v
		}
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open postgres pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &Postgres{pool: pool}, nil
}

// Migrate applies the embedded schema under a session advisory lock so concurrent replicas do not race.
func (p *Postgres) Migrate(ctx context.Context) error {
	ms, err := migrations.All()
	if err != nil {
		return fmt.Errorf("load migrations: %w", err)
	}
	conn, err := p.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire migration connection: %w", err)
	}
	defer conn.Release()
	const lockKey = 0x70756c7365 // "pulse"
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, int64(lockKey)); err != nil {
		return fmt.Errorf("acquire migration lock: %w", err)
	}
	defer func() {
		_, _ = conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock($1)`, int64(lockKey))
	}()
	for _, m := range ms {
		if _, err := conn.Exec(ctx, m.SQL); err != nil {
			return fmt.Errorf("apply migration %s: %w", m.Name, err)
		}
	}
	return nil
}

// Close implements Store.
func (p *Postgres) Close() { p.pool.Close() }

// Ping implements Store.
func (p *Postgres) Ping(ctx context.Context) error { return p.pool.Ping(ctx) }

const jobCols = `id::text, idempotency_key, type, payload, status, attempts, max_attempts, timeout_ms,
	available_at, created_at, updated_at, finished_at, coalesce(lease_owner, ''), lease_expires_at,
	coalesce(current_attempt_id::text, ''), fencing_token, result, last_error`

func scanJob(row pgx.Row) (model.Job, error) {
	var (
		j                  model.Job
		status             string
		timeoutMs, token   int64
		attempts, maxAtt   int32
		finished, leaseExp *time.Time
	)
	err := row.Scan(&j.ID, &j.IdempotencyKey, &j.Type, &j.Payload, &status, &attempts, &maxAtt, &timeoutMs,
		&j.AvailableAt, &j.CreatedAt, &j.UpdatedAt, &finished, &j.LeaseOwner, &leaseExp,
		&j.CurrentAttemptID, &token, &j.Result, &j.LastError)
	if err != nil {
		return model.Job{}, err
	}
	j.Status = model.JobStatus(status)
	j.Attempts, j.MaxAttempts = int(attempts), int(maxAtt)
	j.Timeout = time.Duration(timeoutMs) * time.Millisecond
	j.FencingToken = model.FencingToken(token)
	if finished != nil {
		j.FinishedAt = *finished
	}
	if leaseExp != nil {
		j.LeaseExpiresAt = *leaseExp
	}
	return j, nil
}

func collectJobs(rows pgx.Rows) ([]model.Job, error) {
	defer rows.Close()
	var out []model.Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

// fencedTx runs fn in a transaction whose first statement verifies the fencing token.
func (p *Postgres) fencedTx(ctx context.Context, token model.FencingToken, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		var ok bool
		if err := tx.QueryRow(ctx, `SELECT pulse_fence($1)`, int64(token)).Scan(&ok); err != nil {
			return fmt.Errorf("verify fencing token: %w", err)
		}
		if !ok {
			return fmt.Errorf("%w: token %d", model.ErrStaleFencingToken, token)
		}
		return fn(tx)
	})
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// AdvanceFencingToken implements Store.
func (p *Postgres) AdvanceFencingToken(ctx context.Context, token model.FencingToken) (model.FencingToken, error) {
	var prev int64
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT current_fencing_token FROM fencing_state WHERE id = 1 FOR UPDATE`).Scan(&prev); err != nil {
			return fmt.Errorf("read fencing token: %w", err)
		}
		if model.FencingToken(prev) > token {
			return fmt.Errorf("%w: token %d < current %d", model.ErrStaleFencingToken, token, prev)
		}
		if model.FencingToken(prev) < token {
			if _, err := tx.Exec(ctx, `UPDATE fencing_state SET current_fencing_token = $1, updated_at = now() WHERE id = 1`, int64(token)); err != nil {
				return fmt.Errorf("advance fencing token: %w", err)
			}
		}
		return nil
	})
	return model.FencingToken(prev), err
}

// CurrentFencingToken implements Store.
func (p *Postgres) CurrentFencingToken(ctx context.Context) (model.FencingToken, error) {
	var cur int64
	if err := p.pool.QueryRow(ctx, `SELECT current_fencing_token FROM fencing_state WHERE id = 1`).Scan(&cur); err != nil {
		return 0, fmt.Errorf("read fencing token: %w", err)
	}
	return model.FencingToken(cur), nil
}

// CreateJob implements Store.
func (p *Postgres) CreateJob(ctx context.Context, token model.FencingToken, spec model.JobSpec, opts CreateOptions) (model.Job, bool, error) {
	spec, err := normalizeSpec(spec, opts)
	if err != nil {
		return model.Job{}, false, err
	}
	payload := spec.Payload
	if payload == nil {
		payload = []byte{}
	}
	var (
		job     model.Job
		created bool
	)
	existing := func(tx pgx.Tx) error {
		j, err := scanJob(tx.QueryRow(ctx, `SELECT `+jobCols+` FROM jobs WHERE idempotency_key = $1`, spec.IdempotencyKey))
		if err != nil {
			return err
		}
		if !spec.SameRequest(j) {
			return fmt.Errorf("key %q: %w", spec.IdempotencyKey, model.ErrDuplicateIdempotencyKey)
		}
		job = j
		return nil
	}
	err = p.fencedTx(ctx, token, func(tx pgx.Tx) error {
		err := existing(tx)
		if err == nil || !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if opts.MaxBacklog > 0 {
			var backlog int
			if err := tx.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE status IN ('PENDING','LEASED','RUNNING','FAILED_RETRYABLE')`).Scan(&backlog); err != nil {
				return fmt.Errorf("count backlog: %w", err)
			}
			if backlog >= opts.MaxBacklog {
				return fmt.Errorf("%w: backlog %d >= %d", model.ErrQueueFull, backlog, opts.MaxBacklog)
			}
		}
		j, err := scanJob(tx.QueryRow(ctx, `
			INSERT INTO jobs (id, idempotency_key, type, payload, status, max_attempts, timeout_ms, available_at, fencing_token)
			VALUES ($1::uuid, $2, $3, $4, 'PENDING', $5, $6, now() + $7::double precision * interval '1 millisecond', $8)
			ON CONFLICT (idempotency_key) DO NOTHING
			RETURNING `+jobCols,
			model.NewID(), spec.IdempotencyKey, spec.Type, payload, int32(spec.MaxAttempts),
			spec.Timeout.Milliseconds(), ms(spec.Delay), int64(token)))
		if errors.Is(err, pgx.ErrNoRows) {
			// A concurrent transaction committed the same key first: return its job.
			return existing(tx)
		}
		if err != nil {
			return fmt.Errorf("insert job: %w", err)
		}
		job, created = j, true
		return nil
	})
	if err != nil {
		return model.Job{}, false, fmt.Errorf("create job %q: %w", spec.IdempotencyKey, err)
	}
	return job, created, nil
}

// GetJob implements Store.
func (p *Postgres) GetJob(ctx context.Context, id string) (model.Job, error) {
	if !isUUID(id) {
		return model.Job{}, fmt.Errorf("job %s: %w", id, model.ErrNotFound)
	}
	j, err := scanJob(p.pool.QueryRow(ctx, `SELECT `+jobCols+` FROM jobs WHERE id = $1::uuid`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return model.Job{}, fmt.Errorf("job %s: %w", id, model.ErrNotFound)
	}
	if err != nil {
		return model.Job{}, fmt.Errorf("get job %s: %w", id, err)
	}
	return j, nil
}

// hopSQL applies one FSM edge to a single locked job row. The jobs_enforce_fsm trigger re-validates the edge and
// the table CHECKs guarantee lease/finished columns stay consistent with the status.
const hopSQL = `
UPDATE jobs SET
    status           = $3,
    updated_at       = now(),
    lease_owner      = CASE WHEN $3 IN ('LEASED','RUNNING') THEN lease_owner ELSE NULL END,
    lease_expires_at = CASE WHEN $3 IN ('LEASED','RUNNING') THEN lease_expires_at ELSE NULL END,
    finished_at      = CASE WHEN $3 IN ('SUCCEEDED','DEAD_LETTER','CANCELLED') THEN now() ELSE NULL END,
    available_at     = CASE WHEN $3 = 'PENDING' THEN now() + $4::double precision * interval '1 millisecond' ELSE available_at END,
    last_error       = COALESCE($5::text, last_error),
    result           = CASE WHEN $3 = 'SUCCEEDED' THEN $6::bytea ELSE result END
WHERE id = $1::uuid AND status = $2`

type hopFields struct {
	delay     time.Duration
	lastError *string
	result    []byte
}

func applyHops(ctx context.Context, tx pgx.Tx, jobID string, from model.JobStatus, hops []model.JobStatus, f hopFields) error {
	if err := model.ValidatePath(from, hops...); err != nil {
		return err
	}
	cur := from
	for _, to := range hops {
		tag, err := tx.Exec(ctx, hopSQL, jobID, string(cur), string(to), ms(f.delay), f.lastError, f.result)
		if err != nil {
			return fmt.Errorf("transition %s -> %s: %w", cur, to, err)
		}
		if tag.RowsAffected() != 1 {
			return fmt.Errorf("transition %s -> %s: job %s changed concurrently", cur, to, jobID)
		}
		cur = to
	}
	return nil
}

func strPtr(s string) *string { return &s }

// CancelJob implements Store.
func (p *Postgres) CancelJob(ctx context.Context, token model.FencingToken, id string) (model.Job, error) {
	if !isUUID(id) {
		return model.Job{}, fmt.Errorf("job %s: %w", id, model.ErrNotFound)
	}
	var out model.Job
	err := p.fencedTx(ctx, token, func(tx pgx.Tx) error {
		j, err := scanJob(tx.QueryRow(ctx, `SELECT `+jobCols+` FROM jobs WHERE id = $1::uuid FOR UPDATE`, id))
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("job %s: %w", id, model.ErrNotFound)
		}
		if err != nil {
			return err
		}
		if err := model.ValidateTransition(j.Status, model.StatusCancelled); err != nil {
			return err
		}
		if err := applyHops(ctx, tx, id, j.Status, []model.JobStatus{model.StatusCancelled}, hopFields{lastError: strPtr("cancelled")}); err != nil {
			return err
		}
		if j.Status.IsLeased() {
			if _, err := tx.Exec(ctx, `UPDATE job_attempts SET status = 'CANCELLED', finished_at = now(), error = 'job cancelled'
				WHERE id = $1::uuid AND status IN ('LEASED','RUNNING')`, j.CurrentAttemptID); err != nil {
				return fmt.Errorf("cancel attempt: %w", err)
			}
		}
		out, err = scanJob(tx.QueryRow(ctx, `SELECT `+jobCols+` FROM jobs WHERE id = $1::uuid`, id))
		return err
	})
	if err != nil {
		return model.Job{}, fmt.Errorf("cancel job %s: %w", id, err)
	}
	return out, nil
}

// ListAttempts implements Store.
func (p *Postgres) ListAttempts(ctx context.Context, jobID string) ([]model.Attempt, error) {
	if _, err := p.GetJob(ctx, jobID); err != nil {
		return nil, err
	}
	rows, err := p.pool.Query(ctx, `
		SELECT id::text, job_id::text, attempt_no, worker_id, fencing_token, status, started_at, finished_at, lease_expires_at, error
		  FROM job_attempts WHERE job_id = $1::uuid ORDER BY attempt_no, started_at`, jobID)
	if err != nil {
		return nil, fmt.Errorf("list attempts: %w", err)
	}
	defer rows.Close()
	var out []model.Attempt
	for rows.Next() {
		var (
			a        model.Attempt
			no       int32
			token    int64
			status   string
			finished *time.Time
		)
		if err := rows.Scan(&a.ID, &a.JobID, &no, &a.WorkerID, &token, &status, &a.StartedAt, &finished, &a.LeaseExpiresAt, &a.Error); err != nil {
			return nil, fmt.Errorf("scan attempt: %w", err)
		}
		a.Number, a.FencingToken, a.Status = int(no), model.FencingToken(token), model.AttemptStatus(status)
		if finished != nil {
			a.FinishedAt = *finished
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// RegisterWorker implements Store.
func (p *Postgres) RegisterWorker(ctx context.Context, token model.FencingToken, w model.WorkerInfo) error {
	if w.ID == "" || w.Capacity <= 0 {
		return wrapArg("worker id and positive capacity are required")
	}
	err := p.fencedTx(ctx, token, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO workers (id, addr, capacity, fencing_token) VALUES ($1, $2, $3, $4)
			ON CONFLICT (id) DO UPDATE SET addr = EXCLUDED.addr, capacity = EXCLUDED.capacity,
			    fencing_token = EXCLUDED.fencing_token, last_heartbeat = now()`,
			w.ID, w.Addr, int32(w.Capacity), int64(token))
		return err
	})
	if err != nil {
		return fmt.Errorf("register worker %s: %w", w.ID, err)
	}
	return nil
}

// PruneWorkers implements Store.
func (p *Postgres) PruneWorkers(ctx context.Context, token model.FencingToken, olderThan time.Duration) (int, error) {
	var n int64
	err := p.fencedTx(ctx, token, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			DELETE FROM workers w
			 WHERE w.last_heartbeat < now() - $1::double precision * interval '1 millisecond'
			   AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.lease_owner = w.id AND j.status IN ('LEASED','RUNNING'))`,
			ms(olderThan))
		n = tag.RowsAffected()
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("prune workers: %w", err)
	}
	return int(n), nil
}

const claimSQL = `
WITH candidates AS (
    SELECT id FROM jobs
     WHERE status = 'PENDING' AND available_at <= now()
     ORDER BY available_at, id
     LIMIT $2
     FOR UPDATE SKIP LOCKED
), leased AS (
    UPDATE jobs j
       SET status = 'LEASED', attempts = j.attempts + 1, lease_owner = $1,
           lease_expires_at = now() + $3::double precision * interval '1 millisecond',
           current_attempt_id = gen_random_uuid(), fencing_token = $4, updated_at = now()
      FROM candidates c
     WHERE j.id = c.id AND j.status = 'PENDING'
 RETURNING j.*
), attempts AS (
    INSERT INTO job_attempts (id, job_id, attempt_no, worker_id, fencing_token, status, started_at, lease_expires_at)
    SELECT current_attempt_id, id, attempts, lease_owner, fencing_token, 'LEASED', now(), lease_expires_at FROM leased
)
SELECT ` + jobCols + ` FROM leased ORDER BY available_at, id`

// ClaimPendingJobs implements Store.
func (p *Postgres) ClaimPendingJobs(ctx context.Context, token model.FencingToken, req ClaimRequest) ([]model.Lease, error) {
	if req.WorkerID == "" || req.LeaseTTL <= 0 {
		return nil, wrapArg("worker id and positive lease ttl are required")
	}
	var leases []model.Lease
	err := p.fencedTx(ctx, token, func(tx pgx.Tx) error {
		var capacity int32
		err := tx.QueryRow(ctx, `SELECT capacity FROM workers WHERE id = $1 FOR UPDATE`, req.WorkerID).Scan(&capacity)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("worker %s: %w", req.WorkerID, model.ErrUnknownWorker)
		}
		if err != nil {
			return fmt.Errorf("lock worker: %w", err)
		}
		var active int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE lease_owner = $1 AND status IN ('LEASED','RUNNING')`, req.WorkerID).Scan(&active); err != nil {
			return fmt.Errorf("count active leases: %w", err)
		}
		limit := min(req.Limit, int(capacity)-active)
		if limit <= 0 {
			return nil
		}
		rows, err := tx.Query(ctx, claimSQL, req.WorkerID, limit, ms(req.LeaseTTL), int64(token))
		if err != nil {
			return fmt.Errorf("claim: %w", err)
		}
		jobs, err := collectJobs(rows)
		if err != nil {
			return fmt.Errorf("claim: %w", err)
		}
		for _, j := range jobs {
			leases = append(leases, model.Lease{
				AttemptID: j.CurrentAttemptID, JobID: j.ID, WorkerID: j.LeaseOwner, AttemptNo: j.Attempts,
				Type: j.Type, Payload: j.Payload, Timeout: j.Timeout, ExpiresAt: j.LeaseExpiresAt,
				AvailableAt: j.AvailableAt, FencingToken: token,
			})
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("claim pending jobs for %s: %w", req.WorkerID, err)
	}
	return leases, nil
}

const renewSQL = `
WITH renewed AS (
    UPDATE jobs
       SET lease_expires_at = now() + $3::double precision * interval '1 millisecond',
           status = CASE WHEN status = 'LEASED' THEN 'RUNNING' ELSE status END,
           updated_at = now()
     WHERE current_attempt_id::text = ANY($2::text[]) AND lease_owner = $1
       AND status IN ('LEASED','RUNNING') AND lease_expires_at >= now()
 RETURNING current_attempt_id, lease_expires_at
)
UPDATE job_attempts a
   SET lease_expires_at = r.lease_expires_at,
       status = CASE WHEN a.status = 'LEASED' THEN 'RUNNING' ELSE a.status END
  FROM renewed r
 WHERE a.id = r.current_attempt_id
RETURNING a.id::text`

// RenewLeases implements Store.
func (p *Postgres) RenewLeases(ctx context.Context, token model.FencingToken, req RenewRequest) (RenewResult, error) {
	if req.WorkerID == "" || req.LeaseTTL <= 0 {
		return RenewResult{}, wrapArg("worker id and positive lease ttl are required")
	}
	var res RenewResult
	err := p.fencedTx(ctx, token, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE workers SET last_heartbeat = now() WHERE id = $1`, req.WorkerID)
		if err != nil {
			return fmt.Errorf("touch worker: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return fmt.Errorf("worker %s: %w", req.WorkerID, model.ErrUnknownWorker)
		}
		if len(req.AttemptIDs) == 0 {
			return nil
		}
		rows, err := tx.Query(ctx, renewSQL, req.WorkerID, req.AttemptIDs, ms(req.LeaseTTL))
		if err != nil {
			return fmt.Errorf("renew: %w", err)
		}
		renewed, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return fmt.Errorf("renew: %w", err)
		}
		ok := make(map[string]bool, len(renewed))
		for _, id := range renewed {
			ok[id] = true
		}
		res = RenewResult{}
		for _, id := range req.AttemptIDs {
			if ok[id] {
				res.Renewed = append(res.Renewed, id)
			} else {
				res.Lost = append(res.Lost, id)
			}
		}
		return nil
	})
	if err != nil {
		return RenewResult{}, fmt.Errorf("renew leases for %s: %w", req.WorkerID, err)
	}
	return res, nil
}

// CompleteAttempt implements Store.
func (p *Postgres) CompleteAttempt(ctx context.Context, token model.FencingToken, c model.Completion) (CompleteResult, error) {
	if err := validateCompletion(c); err != nil {
		return CompleteResult{}, err
	}
	if !isUUID(c.AttemptID) {
		return CompleteResult{}, fmt.Errorf("attempt %s: unknown attempt: %w", c.AttemptID, model.ErrLeaseExpired)
	}
	var res CompleteResult
	err := p.fencedTx(ctx, token, func(tx pgx.Tx) error {
		var attemptJob string
		err := tx.QueryRow(ctx, `SELECT job_id::text FROM job_attempts WHERE id = $1::uuid`, c.AttemptID).Scan(&attemptJob)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("attempt %s: unknown attempt: %w", c.AttemptID, model.ErrLeaseExpired)
		}
		if err != nil {
			return fmt.Errorf("read attempt: %w", err)
		}
		if attemptJob != c.JobID {
			return wrapArg(fmt.Sprintf("attempt %s belongs to job %s, not %s", c.AttemptID, attemptJob, c.JobID))
		}
		// Lock order: jobs before job_attempts (same as the reaper and renewal paths).
		j, err := scanJob(tx.QueryRow(ctx, `SELECT `+jobCols+` FROM jobs WHERE id = $1::uuid FOR UPDATE`, c.JobID))
		if err != nil {
			return fmt.Errorf("lock job: %w", err)
		}
		var (
			aStatus, aWorker string
			expired          bool
		)
		if err := tx.QueryRow(ctx, `SELECT status, worker_id, COALESCE($2::timestamptz < now(), false) FROM job_attempts WHERE id = $1::uuid FOR UPDATE`,
			c.AttemptID, nullTime(j.LeaseExpiresAt)).Scan(&aStatus, &aWorker, &expired); err != nil {
			return fmt.Errorf("lock attempt: %w", err)
		}
		owned := j.CurrentAttemptID == c.AttemptID && j.Status.IsLeased() && j.LeaseOwner == c.WorkerID
		if !owned {
			st := model.AttemptStatus(aStatus)
			if st.IsFinal() && st == c.Outcome.AttemptStatus() && aWorker == c.WorkerID {
				res = CompleteResult{Job: j, Duplicate: true}
				return nil
			}
			return fmt.Errorf("attempt %s (status %s) of job %s (status %s, current attempt %s): %w",
				c.AttemptID, aStatus, j.ID, j.Status, j.CurrentAttemptID, model.ErrLeaseExpired)
		}
		if expired {
			return fmt.Errorf("attempt %s: lease expired at %s: %w", c.AttemptID, j.LeaseExpiresAt.Format(time.RFC3339Nano), model.ErrLeaseExpired)
		}
		f := hopFields{}
		switch c.Outcome {
		case model.OutcomeSucceeded:
			f.lastError, f.result = strPtr(""), c.Result
			if f.result == nil {
				f.result = []byte{}
			}
		case model.OutcomeFailed:
			f.lastError = strPtr(c.Error)
		case model.OutcomeReleased:
			f.lastError = strPtr("lease released: " + c.Error)
		}
		if err := applyHops(ctx, tx, c.JobID, j.Status, completionHops(j.Status, c), f); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE job_attempts SET status = $2, finished_at = now(), error = $3 WHERE id = $1::uuid`,
			c.AttemptID, string(c.Outcome.AttemptStatus()), c.Error); err != nil {
			return fmt.Errorf("finish attempt: %w", err)
		}
		res.Job, err = scanJob(tx.QueryRow(ctx, `SELECT `+jobCols+` FROM jobs WHERE id = $1::uuid`, c.JobID))
		return err
	})
	if err != nil {
		return CompleteResult{}, fmt.Errorf("complete attempt %s: %w", c.AttemptID, err)
	}
	return res, nil
}

func nullTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

const reapSQL = `
WITH expired AS (
    SELECT id FROM jobs
     WHERE status IN ('LEASED','RUNNING') AND lease_expires_at < now()
     ORDER BY lease_expires_at
     LIMIT $1
     FOR UPDATE SKIP LOCKED
), reaped AS (
    UPDATE jobs j
       SET status = 'FAILED_RETRYABLE', last_error = 'lease expired (worker ' || j.lease_owner || ')',
           lease_owner = NULL, lease_expires_at = NULL, updated_at = now()
      FROM expired e
     WHERE j.id = e.id
 RETURNING j.*
), attempts AS (
    UPDATE job_attempts a
       SET status = 'EXPIRED', finished_at = now(), error = 'lease expired'
      FROM reaped r
     WHERE a.id = r.current_attempt_id AND a.status IN ('LEASED','RUNNING')
)
SELECT ` + jobCols + ` FROM reaped`

// ReapExpiredLeases implements Store.
func (p *Postgres) ReapExpiredLeases(ctx context.Context, token model.FencingToken, limit int) ([]model.Job, error) {
	if limit <= 0 {
		limit = 1000
	}
	var out []model.Job
	err := p.fencedTx(ctx, token, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, reapSQL, limit)
		if err != nil {
			return err
		}
		out, err = collectJobs(rows)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("reap expired leases: %w", err)
	}
	return out, nil
}

// ListRetryable implements Store.
func (p *Postgres) ListRetryable(ctx context.Context, limit int) ([]model.Job, error) {
	if limit <= 0 {
		limit = 1000
	}
	rows, err := p.pool.Query(ctx, `SELECT `+jobCols+` FROM jobs WHERE status = 'FAILED_RETRYABLE' ORDER BY updated_at, id LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list retryable: %w", err)
	}
	jobs, err := collectJobs(rows)
	if err != nil {
		return nil, fmt.Errorf("list retryable: %w", err)
	}
	return jobs, nil
}

// ResolveRetryable implements Store.
func (p *Postgres) ResolveRetryable(ctx context.Context, token model.FencingToken, rs []Resolution) (ResolveResult, error) {
	var res ResolveResult
	if len(rs) == 0 {
		return res, nil
	}
	err := p.fencedTx(ctx, token, func(tx pgx.Tx) error {
		res = ResolveResult{}
		b := &pgx.Batch{}
		for _, r := range rs {
			if !isUUID(r.JobID) {
				continue
			}
			if r.DeadLetter {
				b.Queue(`UPDATE jobs SET status = 'DEAD_LETTER', finished_at = now(), updated_at = now(),
					last_error = CASE WHEN $3 = '' THEN last_error ELSE $3 END
					WHERE id = $1::uuid AND status = 'FAILED_RETRYABLE' AND attempts = $2`, r.JobID, int32(r.ExpectedAttempts), r.Reason)
			} else {
				b.Queue(`UPDATE jobs SET status = 'PENDING', updated_at = now(),
					available_at = now() + $3::double precision * interval '1 millisecond'
					WHERE id = $1::uuid AND status = 'FAILED_RETRYABLE' AND attempts = $2`, r.JobID, int32(r.ExpectedAttempts), ms(max(r.Delay, 0)))
			}
		}
		br := tx.SendBatch(ctx, b)
		for _, r := range rs {
			if !isUUID(r.JobID) {
				continue
			}
			tag, err := br.Exec()
			if err != nil {
				_ = br.Close()
				return fmt.Errorf("resolve job %s: %w", r.JobID, err)
			}
			if tag.RowsAffected() == 1 {
				if r.DeadLetter {
					res.DeadLettered = append(res.DeadLettered, r.JobID)
				} else {
					res.Requeued = append(res.Requeued, r.JobID)
				}
			}
		}
		return br.Close()
	})
	if err != nil {
		return ResolveResult{}, fmt.Errorf("resolve retryable: %w", err)
	}
	return res, nil
}

// Stats implements Store.
func (p *Postgres) Stats(ctx context.Context) (Stats, error) {
	rows, err := p.pool.Query(ctx, `SELECT status, count(*) FROM jobs GROUP BY status`)
	if err != nil {
		return Stats{}, fmt.Errorf("stats: %w", err)
	}
	defer rows.Close()
	s := Stats{ByStatus: map[model.JobStatus]int{}}
	for rows.Next() {
		var (
			st string
			n  int
		)
		if err := rows.Scan(&st, &n); err != nil {
			return Stats{}, fmt.Errorf("stats: %w", err)
		}
		s.ByStatus[model.JobStatus(st)] = n
	}
	return s, rows.Err()
}

func isUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F') {
				return false
			}
		}
	}
	return true
}
