-- pulse-scheduler schema (PostgreSQL 16). Idempotent: safe to apply repeatedly.
--
-- Invariants enforced by the database itself (defence in depth for the Go-side checks):
--   * job/attempt statuses are constrained by CHECKs;
--   * every job status change must be a legal FSM edge (trigger jobs_enforce_fsm);
--   * a leased job always has an owner and an expiry, a non-leased job never does;
--   * the fencing token can never move backwards (trigger fencing_state_monotonic);
--   * a job can have at most one SUCCEEDED attempt (no duplicate final commits).
--
-- Lock ordering used by the application: fencing_state -> workers -> jobs -> job_attempts.

CREATE TABLE IF NOT EXISTS fencing_state (
    id                    SMALLINT    PRIMARY KEY CHECK (id = 1),
    current_fencing_token BIGINT      NOT NULL DEFAULT 0 CHECK (current_fencing_token >= 0),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO fencing_state (id, current_fencing_token) VALUES (1, 0) ON CONFLICT (id) DO NOTHING;

CREATE OR REPLACE FUNCTION pulse_fencing_monotonic() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.current_fencing_token < OLD.current_fencing_token THEN
        RAISE EXCEPTION 'stale fencing token % < %', NEW.current_fencing_token, OLD.current_fencing_token
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS fencing_state_monotonic ON fencing_state;
CREATE TRIGGER fencing_state_monotonic
    BEFORE UPDATE ON fencing_state
    FOR EACH ROW EXECUTE FUNCTION pulse_fencing_monotonic();

-- pulse_fence atomically verifies (and, for a newer term, advances) the fencing token. It must be called at the
-- start of every leader write transaction. Returns false when the caller's token is stale.
-- The bump takes a row-exclusive lock only when a new term starts; steady-state writes take FOR SHARE so they do
-- not serialise each other, while a newer leader's bump waits for in-flight writes of the old term to finish.
CREATE OR REPLACE FUNCTION pulse_fence(token BIGINT) RETURNS BOOLEAN
LANGUAGE plpgsql AS $$
BEGIN
    UPDATE fencing_state SET current_fencing_token = token, updated_at = now()
     WHERE id = 1 AND current_fencing_token < token;
    PERFORM 1 FROM fencing_state WHERE id = 1 AND current_fencing_token <= token FOR SHARE;
    RETURN FOUND;
END;
$$;

CREATE TABLE IF NOT EXISTS workers (
    id             TEXT        PRIMARY KEY,
    addr           TEXT        NOT NULL DEFAULT '',
    capacity       INTEGER     NOT NULL CHECK (capacity > 0),
    fencing_token  BIGINT      NOT NULL DEFAULT 0,
    registered_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_heartbeat TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS jobs (
    id                 UUID        PRIMARY KEY,
    idempotency_key    TEXT        NOT NULL CHECK (idempotency_key <> ''),
    type               TEXT        NOT NULL CHECK (type <> ''),
    payload            BYTEA       NOT NULL DEFAULT '\x'::bytea,
    status             TEXT        NOT NULL DEFAULT 'PENDING'
        CONSTRAINT jobs_status_valid CHECK (status IN
            ('PENDING', 'LEASED', 'RUNNING', 'SUCCEEDED', 'FAILED_RETRYABLE', 'DEAD_LETTER', 'CANCELLED')),
    attempts           INTEGER     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts       INTEGER     NOT NULL CHECK (max_attempts >= 1),
    timeout_ms         BIGINT      NOT NULL DEFAULT 0 CHECK (timeout_ms >= 0),
    available_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at        TIMESTAMPTZ,
    lease_owner        TEXT,
    lease_expires_at   TIMESTAMPTZ,
    current_attempt_id UUID,
    fencing_token      BIGINT      NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    result             BYTEA,
    last_error         TEXT        NOT NULL DEFAULT '',
    CONSTRAINT jobs_lease_consistent CHECK (
        (status IN ('LEASED', 'RUNNING')) = (lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL)),
    CONSTRAINT jobs_finished_consistent CHECK (
        (status IN ('SUCCEEDED', 'DEAD_LETTER', 'CANCELLED')) = (finished_at IS NOT NULL))
);

CREATE UNIQUE INDEX IF NOT EXISTS jobs_idempotency_key_uidx ON jobs (idempotency_key);
-- Claim path: SELECT ... WHERE status = 'PENDING' AND available_at <= now() ORDER BY available_at
-- FOR UPDATE SKIP LOCKED. Retry sweeps scan FAILED_RETRYABLE through the same partial index.
CREATE INDEX IF NOT EXISTS jobs_dispatch_idx ON jobs (status, available_at)
    WHERE status IN ('PENDING', 'FAILED_RETRYABLE');
-- Reaper path and per-worker capacity accounting.
CREATE INDEX IF NOT EXISTS jobs_lease_expiry_idx ON jobs (lease_expires_at)
    WHERE status IN ('LEASED', 'RUNNING');
CREATE INDEX IF NOT EXISTS jobs_lease_owner_idx ON jobs (lease_owner)
    WHERE status IN ('LEASED', 'RUNNING');

CREATE OR REPLACE FUNCTION pulse_job_transition_allowed(from_status TEXT, to_status TEXT) RETURNS BOOLEAN
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE from_status
        WHEN 'PENDING'          THEN to_status IN ('LEASED', 'CANCELLED')
        WHEN 'LEASED'           THEN to_status IN ('RUNNING', 'FAILED_RETRYABLE', 'CANCELLED')
        WHEN 'RUNNING'          THEN to_status IN ('SUCCEEDED', 'FAILED_RETRYABLE', 'CANCELLED')
        WHEN 'FAILED_RETRYABLE' THEN to_status IN ('PENDING', 'DEAD_LETTER', 'CANCELLED')
        ELSE FALSE
    END;
$$;

CREATE OR REPLACE FUNCTION pulse_enforce_job_fsm() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status IS DISTINCT FROM OLD.status
       AND NOT pulse_job_transition_allowed(OLD.status, NEW.status) THEN
        RAISE EXCEPTION 'invalid job state transition % -> % for job %', OLD.status, NEW.status, OLD.id
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS jobs_enforce_fsm ON jobs;
CREATE TRIGGER jobs_enforce_fsm
    BEFORE UPDATE OF status ON jobs
    FOR EACH ROW EXECUTE FUNCTION pulse_enforce_job_fsm();

CREATE TABLE IF NOT EXISTS job_attempts (
    id               UUID        PRIMARY KEY,
    job_id           UUID        NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    attempt_no       INTEGER     NOT NULL CHECK (attempt_no >= 1),
    worker_id        TEXT        NOT NULL,
    fencing_token    BIGINT      NOT NULL CHECK (fencing_token >= 0),
    status           TEXT        NOT NULL
        CONSTRAINT job_attempts_status_valid CHECK (status IN
            ('LEASED', 'RUNNING', 'SUCCEEDED', 'FAILED', 'EXPIRED', 'RELEASED', 'CANCELLED')),
    started_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at      TIMESTAMPTZ,
    lease_expires_at TIMESTAMPTZ NOT NULL,
    error            TEXT        NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS job_attempts_job_idx ON job_attempts (job_id, attempt_no);
-- Exactly-once final commit: the database refuses a second successful attempt for the same job.
CREATE UNIQUE INDEX IF NOT EXISTS job_attempts_one_success_uidx ON job_attempts (job_id)
    WHERE status = 'SUCCEEDED';
