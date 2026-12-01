// Package api is the typed RPC contract of pulse-scheduler. It mirrors proto/scheduler.proto 1:1 and ships an
// HTTP/2 (h2c) + JSON transport: every RPC is POST /pulse.v1.SchedulerService/<Method> with protojson-style
// bodies (proto field names, base64 bytes, RFC 3339 timestamps, enum names as strings).
package api

import (
	"context"
	"time"
)

// ServicePrefix is the HTTP path prefix of SchedulerService (the gRPC full service name).
const ServicePrefix = "/pulse.v1.SchedulerService/"

// RPC method names.
const (
	MethodSubmitJob       = "SubmitJob"
	MethodGetJob          = "GetJob"
	MethodCancelJob       = "CancelJob"
	MethodRegisterWorker  = "RegisterWorker"
	MethodHeartbeat       = "Heartbeat"
	MethodPollAssignments = "PollAssignments"
	MethodAckResult       = "AckResult"
)

// SchedulerService mirrors `service SchedulerService` in proto/scheduler.proto. It is implemented by the
// dispatcher (server side) and by Client (remote side).
type SchedulerService interface {
	SubmitJob(ctx context.Context, req *SubmitJobRequest) (*SubmitJobResponse, error)
	GetJob(ctx context.Context, req *GetJobRequest) (*GetJobResponse, error)
	CancelJob(ctx context.Context, req *CancelJobRequest) (*CancelJobResponse, error)
	RegisterWorker(ctx context.Context, req *RegisterWorkerRequest) (*RegisterWorkerResponse, error)
	Heartbeat(ctx context.Context, req *HeartbeatRequest) (*HeartbeatResponse, error)
	PollAssignments(ctx context.Context, req *PollAssignmentsRequest) (*PollAssignmentsResponse, error)
	AckResult(ctx context.Context, req *AckResultRequest) (*AckResultResponse, error)
}

// JobStatus mirrors enum JobStatus.
type JobStatus string

// JobStatus values.
const (
	JobStatusPending         JobStatus = "PENDING"
	JobStatusLeased          JobStatus = "LEASED"
	JobStatusRunning         JobStatus = "RUNNING"
	JobStatusSucceeded       JobStatus = "SUCCEEDED"
	JobStatusFailedRetryable JobStatus = "FAILED_RETRYABLE"
	JobStatusDeadLetter      JobStatus = "DEAD_LETTER"
	JobStatusCancelled       JobStatus = "CANCELLED"
)

// AttemptOutcome mirrors enum AttemptOutcome.
type AttemptOutcome string

// AttemptOutcome values.
const (
	OutcomeSucceeded AttemptOutcome = "OUTCOME_SUCCEEDED"
	OutcomeFailed    AttemptOutcome = "OUTCOME_FAILED"
	OutcomeReleased  AttemptOutcome = "OUTCOME_RELEASED"
)

// Job mirrors message Job.
type Job struct {
	ID               string     `json:"id"`
	IdempotencyKey   string     `json:"idempotency_key"`
	Type             string     `json:"type"`
	Payload          []byte     `json:"payload,omitempty"`
	Status           JobStatus  `json:"status"`
	Attempts         int32      `json:"attempts"`
	MaxAttempts      int32      `json:"max_attempts"`
	TimeoutMs        int64      `json:"timeout_ms"`
	AvailableAt      time.Time  `json:"available_at"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
	FinishedAt       *time.Time `json:"finished_at,omitempty"`
	LeaseOwner       string     `json:"lease_owner,omitempty"`
	LeaseExpiresAt   *time.Time `json:"lease_expires_at,omitempty"`
	CurrentAttemptID string     `json:"current_attempt_id,omitempty"`
	FencingToken     int64      `json:"fencing_token"`
	Result           []byte     `json:"result,omitempty"`
	LastError        string     `json:"last_error,omitempty"`
}

// SubmitJobRequest mirrors message SubmitJobRequest.
type SubmitJobRequest struct {
	IdempotencyKey string `json:"idempotency_key"`
	Type           string `json:"type"`
	Payload        []byte `json:"payload,omitempty"`
	MaxAttempts    int32  `json:"max_attempts,omitempty"`
	TimeoutMs      int64  `json:"timeout_ms,omitempty"`
	DelayMs        int64  `json:"delay_ms,omitempty"`
}

// SubmitJobResponse mirrors message SubmitJobResponse.
type SubmitJobResponse struct {
	Job     *Job `json:"job"`
	Created bool `json:"created"`
}

// GetJobRequest mirrors message GetJobRequest.
type GetJobRequest struct {
	JobID string `json:"job_id"`
}

// GetJobResponse mirrors message GetJobResponse.
type GetJobResponse struct {
	Job *Job `json:"job"`
}

// CancelJobRequest mirrors message CancelJobRequest.
type CancelJobRequest struct {
	JobID string `json:"job_id"`
}

// CancelJobResponse mirrors message CancelJobResponse.
type CancelJobResponse struct {
	Job *Job `json:"job"`
}

// RegisterWorkerRequest mirrors message RegisterWorkerRequest.
type RegisterWorkerRequest struct {
	WorkerID string `json:"worker_id"`
	Addr     string `json:"addr,omitempty"`
	Capacity int32  `json:"capacity"`
}

// RegisterWorkerResponse mirrors message RegisterWorkerResponse.
type RegisterWorkerResponse struct {
	LeaseTTLMs          int64 `json:"lease_ttl_ms"`
	HeartbeatIntervalMs int64 `json:"heartbeat_interval_ms"`
	FencingToken        int64 `json:"fencing_token"`
}

// HeartbeatRequest mirrors message HeartbeatRequest.
type HeartbeatRequest struct {
	WorkerID         string   `json:"worker_id"`
	ActiveAttemptIDs []string `json:"active_attempt_ids,omitempty"`
}

// HeartbeatResponse mirrors message HeartbeatResponse.
type HeartbeatResponse struct {
	RenewedAttemptIDs []string `json:"renewed_attempt_ids,omitempty"`
	LostAttemptIDs    []string `json:"lost_attempt_ids,omitempty"`
	LeaseTTLMs        int64    `json:"lease_ttl_ms"`
}

// PollAssignmentsRequest mirrors message PollAssignmentsRequest.
type PollAssignmentsRequest struct {
	WorkerID       string `json:"worker_id"`
	MaxAssignments int32  `json:"max_assignments"`
	WaitMs         int64  `json:"wait_ms,omitempty"`
}

// Assignment mirrors message Assignment.
type Assignment struct {
	AttemptID      string    `json:"attempt_id"`
	JobID          string    `json:"job_id"`
	Type           string    `json:"type"`
	Payload        []byte    `json:"payload,omitempty"`
	AttemptNo      int32     `json:"attempt_no"`
	TimeoutMs      int64     `json:"timeout_ms,omitempty"`
	LeaseExpiresAt time.Time `json:"lease_expires_at"`
	FencingToken   int64     `json:"fencing_token"`
}

// PollAssignmentsResponse mirrors message PollAssignmentsResponse.
type PollAssignmentsResponse struct {
	Assignments []Assignment `json:"assignments,omitempty"`
}

// AckResultRequest mirrors message AckResultRequest.
type AckResultRequest struct {
	WorkerID  string         `json:"worker_id"`
	AttemptID string         `json:"attempt_id"`
	JobID     string         `json:"job_id"`
	Outcome   AttemptOutcome `json:"outcome"`
	Result    []byte         `json:"result,omitempty"`
	Error     string         `json:"error,omitempty"`
	Retryable bool           `json:"retryable,omitempty"`
}

// AckResultResponse mirrors message AckResultResponse.
type AckResultResponse struct {
	JobStatus JobStatus `json:"job_status"`
	Duplicate bool      `json:"duplicate"`
}
