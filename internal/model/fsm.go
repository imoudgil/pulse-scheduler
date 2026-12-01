package model

import "fmt"

// transitions is the single source of truth for the job FSM:
//
//	PENDING ──► LEASED ──► RUNNING ──► SUCCEEDED
//	   ▲          │           │
//	   │          └───────────┴──► FAILED_RETRYABLE ──► DEAD_LETTER
//	   └─────────────────────────────────┘
//
// plus CANCELLED from every non-terminal state. LEASED → FAILED_RETRYABLE covers leases that expire (or are
// released) before the worker reports that execution started. migrations/001_init.sql mirrors this table in
// pulse_job_transition_allowed().
var transitions = map[JobStatus][]JobStatus{
	StatusPending:         {StatusLeased, StatusCancelled},
	StatusLeased:          {StatusRunning, StatusFailedRetryable, StatusCancelled},
	StatusRunning:         {StatusSucceeded, StatusFailedRetryable, StatusCancelled},
	StatusFailedRetryable: {StatusPending, StatusDeadLetter, StatusCancelled},
	StatusSucceeded:       nil,
	StatusDeadLetter:      nil,
	StatusCancelled:       nil,
}

// CanTransition reports whether the FSM allows moving a job from one state to another.
func CanTransition(from, to JobStatus) bool {
	for _, next := range transitions[from] {
		if next == to {
			return true
		}
	}
	return false
}

// ValidateTransition returns an error wrapping ErrInvalidTransition when from → to is not a legal edge.
func ValidateTransition(from, to JobStatus) error {
	if !from.Valid() || !to.Valid() {
		return fmt.Errorf("%w: unknown status %q -> %q", ErrInvalidTransition, from, to)
	}
	if !CanTransition(from, to) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, from, to)
	}
	return nil
}

// ValidatePath validates every hop of a multi-step transition, e.g. RUNNING → FAILED_RETRYABLE → DEAD_LETTER.
func ValidatePath(from JobStatus, hops ...JobStatus) error {
	cur := from
	for _, next := range hops {
		if err := ValidateTransition(cur, next); err != nil {
			return err
		}
		cur = next
	}
	return nil
}
