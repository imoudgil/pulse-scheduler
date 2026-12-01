// Package model defines the core domain types, the job finite state machine and the sentinel errors shared by
// every pulse-scheduler component.
package model

import (
	"bytes"
	"time"
)

// FencingToken is a monotonically increasing leadership epoch. Every leader-to-store mutation carries the token
// of the term that issued it; the store rejects tokens older than the newest one it has observed.
type FencingToken int64

// JobStatus is the lifecycle state of a job. See ValidateTransition for the legal edges.
type JobStatus string

// Job states.
const (
	StatusPending         JobStatus = "PENDING"
	StatusLeased          JobStatus = "LEASED"
	StatusRunning         JobStatus = "RUNNING"
	StatusSucceeded       JobStatus = "SUCCEEDED"
	StatusFailedRetryable JobStatus = "FAILED_RETRYABLE"
	StatusDeadLetter      JobStatus = "DEAD_LETTER"
	StatusCancelled       JobStatus = "CANCELLED"
)

// AllStatuses lists every job state in lifecycle order.
var AllStatuses = []JobStatus{
	StatusPending, StatusLeased, StatusRunning, StatusSucceeded,
	StatusFailedRetryable, StatusDeadLetter, StatusCancelled,
}

// Valid reports whether s is a known job state.
func (s JobStatus) Valid() bool {
	_, ok := transitions[s]
	return ok
}

// IsTerminal reports whether no further transitions are possible from s.
func (s JobStatus) IsTerminal() bool {
	return s == StatusSucceeded || s == StatusDeadLetter || s == StatusCancelled
}

// IsLeased reports whether a job in state s is owned by a worker lease.
func (s JobStatus) IsLeased() bool { return s == StatusLeased || s == StatusRunning }

// AttemptStatus is the state of a single execution attempt of a job.
type AttemptStatus string

// Attempt states.
const (
	AttemptLeased    AttemptStatus = "LEASED"
	AttemptRunning   AttemptStatus = "RUNNING"
	AttemptSucceeded AttemptStatus = "SUCCEEDED"
	AttemptFailed    AttemptStatus = "FAILED"
	AttemptExpired   AttemptStatus = "EXPIRED"
	AttemptReleased  AttemptStatus = "RELEASED"
	AttemptCancelled AttemptStatus = "CANCELLED"
)

// IsFinal reports whether the attempt no longer owns a lease.
func (s AttemptStatus) IsFinal() bool { return s != AttemptLeased && s != AttemptRunning }

// Outcome is the result a worker reports for an attempt.
type Outcome string

// Attempt outcomes.
const (
	OutcomeSucceeded Outcome = "SUCCEEDED"
	OutcomeFailed    Outcome = "FAILED"
	OutcomeReleased  Outcome = "RELEASED"
)

// AttemptStatus maps a reported outcome to the final attempt state it produces.
func (o Outcome) AttemptStatus() AttemptStatus {
	switch o {
	case OutcomeSucceeded:
		return AttemptSucceeded
	case OutcomeFailed:
		return AttemptFailed
	case OutcomeReleased:
		return AttemptReleased
	default:
		return ""
	}
}

// Valid reports whether o is a known outcome.
func (o Outcome) Valid() bool { return o.AttemptStatus() != "" }

// Job is a unit of work tracked by the scheduler.
type Job struct {
	ID               string
	IdempotencyKey   string
	Type             string
	Payload          []byte
	Status           JobStatus
	Attempts         int
	MaxAttempts      int
	Timeout          time.Duration
	AvailableAt      time.Time
	CreatedAt        time.Time
	UpdatedAt        time.Time
	FinishedAt       time.Time
	LeaseOwner       string
	LeaseExpiresAt   time.Time
	CurrentAttemptID string
	FencingToken     FencingToken
	Result           []byte
	LastError        string
}

// Clone returns a deep copy of j so callers never share mutable byte slices with a store.
func (j Job) Clone() Job {
	j.Payload = bytes.Clone(j.Payload)
	j.Result = bytes.Clone(j.Result)
	return j
}

// JobSpec describes a job submission.
type JobSpec struct {
	IdempotencyKey string
	Type           string
	Payload        []byte
	MaxAttempts    int
	Timeout        time.Duration
	Delay          time.Duration
}

// SameRequest reports whether spec describes the same submission as the existing job, which decides between
// idempotent replay and ErrDuplicateIdempotencyKey.
func (spec JobSpec) SameRequest(j Job) bool {
	return spec.Type == j.Type && bytes.Equal(spec.Payload, j.Payload)
}

// Attempt is one leased execution of a job.
type Attempt struct {
	ID             string
	JobID          string
	Number         int
	WorkerID       string
	FencingToken   FencingToken
	Status         AttemptStatus
	StartedAt      time.Time
	FinishedAt     time.Time
	LeaseExpiresAt time.Time
	Error          string
}

// Lease is the grant handed to a worker when it claims a job.
type Lease struct {
	AttemptID    string
	JobID        string
	WorkerID     string
	AttemptNo    int
	Type         string
	Payload      []byte
	Timeout      time.Duration
	ExpiresAt    time.Time
	AvailableAt  time.Time
	FencingToken FencingToken
}

// WorkerInfo is the registry entry of a worker process.
type WorkerInfo struct {
	ID            string
	Addr          string
	Capacity      int
	RegisteredAt  time.Time
	LastHeartbeat time.Time
}

// Completion is a worker-reported attempt result.
type Completion struct {
	AttemptID string
	JobID     string
	WorkerID  string
	Outcome   Outcome
	Result    []byte
	Error     string
	Retryable bool
}
