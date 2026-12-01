package model

import "errors"

// Sentinel errors. Callers must compare with errors.Is; implementations wrap them with context.
var (
	// ErrStaleFencingToken is returned when a mutation carries a fencing token older than the newest token the
	// store has observed, i.e. the caller is a deposed ("zombie") leader.
	ErrStaleFencingToken = errors.New("stale fencing token")
	// ErrInvalidTransition is returned when a state change violates the job FSM.
	ErrInvalidTransition = errors.New("invalid job state transition")
	// ErrDuplicateIdempotencyKey is returned when an idempotency key is reused with a different request.
	ErrDuplicateIdempotencyKey = errors.New("idempotency key already used with a different request")
	// ErrQueueFull is returned when admission control rejects a submission (backpressure).
	ErrQueueFull = errors.New("queue full")
	// ErrLeaseExpired is returned when an attempt no longer owns a valid lease (expired, reaped, reassigned or
	// cancelled). Late acknowledgements from zombie workers fail with this error.
	ErrLeaseExpired = errors.New("lease expired or no longer owned")
	// ErrNotFound is returned when a job or attempt does not exist.
	ErrNotFound = errors.New("not found")
	// ErrNotLeader is returned by scheduler replicas that do not currently hold leadership.
	ErrNotLeader = errors.New("not the leader")
	// ErrUnknownWorker is returned when a worker must (re-)register before polling or heartbeating.
	ErrUnknownWorker = errors.New("unknown worker")
	// ErrInvalidArgument is returned for malformed requests.
	ErrInvalidArgument = errors.New("invalid argument")
)
