package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/imoudgil/pulse-scheduler/internal/model"
)

// Error codes (message Error.code).
const (
	CodeInvalidArgument         = "INVALID_ARGUMENT"
	CodeNotFound                = "NOT_FOUND"
	CodeNotLeader               = "NOT_LEADER"
	CodeQueueFull               = "QUEUE_FULL"
	CodeInvalidTransition       = "INVALID_TRANSITION"
	CodeDuplicateIdempotencyKey = "DUPLICATE_IDEMPOTENCY_KEY"
	CodeLeaseExpired            = "LEASE_EXPIRED"
	CodeStaleFencingToken       = "STALE_FENCING_TOKEN"
	CodeUnknownWorker           = "UNKNOWN_WORKER"
	CodeUnavailable             = "UNAVAILABLE"
	CodeDeadlineExceeded        = "DEADLINE_EXCEEDED"
	CodeCanceled                = "CANCELLED"
	CodeInternal                = "INTERNAL"
)

var codeTable = []struct {
	code     string
	status   int
	sentinel error
}{
	// Order matters: a fenced (stale) leader error also wraps ErrNotLeader and must map to STALE_FENCING_TOKEN.
	{CodeStaleFencingToken, http.StatusServiceUnavailable, model.ErrStaleFencingToken},
	{CodeNotLeader, http.StatusServiceUnavailable, model.ErrNotLeader},
	{CodeQueueFull, http.StatusTooManyRequests, model.ErrQueueFull},
	{CodeInvalidTransition, http.StatusConflict, model.ErrInvalidTransition},
	{CodeDuplicateIdempotencyKey, http.StatusConflict, model.ErrDuplicateIdempotencyKey},
	{CodeLeaseExpired, http.StatusGone, model.ErrLeaseExpired},
	{CodeNotFound, http.StatusNotFound, model.ErrNotFound},
	{CodeUnknownWorker, http.StatusPreconditionFailed, model.ErrUnknownWorker},
	{CodeInvalidArgument, http.StatusBadRequest, model.ErrInvalidArgument},
	{CodeDeadlineExceeded, http.StatusGatewayTimeout, context.DeadlineExceeded},
	{CodeCanceled, 499, context.Canceled},
}

// Error is the wire error envelope (message Error). It unwraps to the matching model sentinel so callers inside
// this module can use errors.Is(err, model.ErrLeaseExpired) on client errors.
type Error struct {
	Code       string `json:"code"`
	Message    string `json:"message"`
	LeaderHint string `json:"leader_hint,omitempty"`
}

func (e *Error) Error() string {
	if e.LeaderHint != "" {
		return fmt.Sprintf("%s: %s (leader hint %s)", e.Code, e.Message, e.LeaderHint)
	}
	return e.Code + ": " + e.Message
}

// Unwrap maps the wire code back to its sentinel.
func (e *Error) Unwrap() error {
	for _, c := range codeTable {
		if c.code == e.Code {
			return c.sentinel
		}
	}
	return nil
}

// HTTPStatus returns the HTTP status used for this code.
func (e *Error) HTTPStatus() int {
	for _, c := range codeTable {
		if c.code == e.Code {
			return c.status
		}
	}
	if e.Code == CodeUnavailable {
		return http.StatusServiceUnavailable
	}
	return http.StatusInternalServerError
}

// Retryable reports whether the call may succeed on another replica or later (failover-class errors).
func (e *Error) Retryable() bool {
	switch e.Code {
	case CodeNotLeader, CodeStaleFencingToken, CodeUnavailable:
		return true
	}
	return false
}

// CodeOf returns the wire code of err ("" for nil).
func CodeOf(err error) string {
	if err == nil {
		return ""
	}
	return ToError(err).Code
}

// ToError converts any error into the wire envelope.
func ToError(err error) *Error {
	var ae *Error
	if errors.As(err, &ae) {
		return ae
	}
	out := &Error{Code: CodeInternal, Message: err.Error()}
	for _, c := range codeTable {
		if errors.Is(err, c.sentinel) {
			out.Code = c.code
			break
		}
	}
	var hinter interface{ LeaderHint() string }
	if errors.As(err, &hinter) {
		out.LeaderHint = hinter.LeaderHint()
	}
	return out
}
