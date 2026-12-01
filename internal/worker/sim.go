package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"
)

// SimPayload is the JSON payload understood by SimExecutor.
type SimPayload struct {
	// Kind is informational: "fast", "slow", "flaky" or "poison".
	Kind string `json:"kind"`
	// SleepMs is the simulated work duration.
	SleepMs int `json:"sleep_ms"`
	// FailAttempts makes attempts 1..FailAttempts fail with a transient error.
	FailAttempts int `json:"fail_attempts,omitempty"`
	// Poison makes every attempt fail (retryable unless Permanent is set) so the job ends in DEAD_LETTER.
	Poison    bool `json:"poison,omitempty"`
	Permanent bool `json:"permanent,omitempty"`
}

// SimResult is the JSON result produced by SimExecutor.
type SimResult struct {
	JobID     string `json:"job_id"`
	AttemptID string `json:"attempt_id"`
	WorkerID  string `json:"worker_id"`
	AttemptNo int    `json:"attempt_no"`
}

// SimExecutor deterministically simulates work: sleeps honour cancellation, flaky jobs fail their first
// FailAttempts attempts, poison jobs always fail. Every finished execution is recorded in the optional Ledger.
type SimExecutor struct {
	Ledger *Ledger
}

// Execute implements Executor.
func (s SimExecutor) Execute(ctx context.Context, t Task) ([]byte, error) {
	var p SimPayload
	if len(t.Payload) > 0 {
		if err := json.Unmarshal(t.Payload, &p); err != nil {
			return nil, Permanent(fmt.Errorf("decode payload: %w", err))
		}
	}
	if p.SleepMs > 0 {
		timer := time.NewTimer(time.Duration(p.SleepMs) * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	var err error
	switch {
	case p.Poison && p.Permanent:
		err = Permanent(errors.New("poison pill"))
	case p.Poison:
		err = errors.New("poison pill")
	case t.AttemptNo <= p.FailAttempts:
		err = fmt.Errorf("transient failure on attempt %d/%d", t.AttemptNo, p.FailAttempts)
	}
	var out []byte
	if err == nil {
		out, _ = json.Marshal(SimResult{JobID: t.JobID, AttemptID: t.AttemptID, WorkerID: t.WorkerID, AttemptNo: t.AttemptNo})
	}
	if s.Ledger != nil {
		s.Ledger.record(t, out, err)
	}
	return out, err
}

// Execution is one finished execution observed by the Ledger.
type Execution struct {
	AttemptID string
	WorkerID  string
	Result    []byte
	Err       string
}

// Ledger records every execution so tests can prove that the committed result came from the lease holder and
// that duplicates (at-least-once execution) never became duplicate commits.
type Ledger struct {
	mu   sync.Mutex
	runs map[string][]Execution
}

// NewLedger returns an empty ledger.
func NewLedger() *Ledger { return &Ledger{runs: make(map[string][]Execution)} }

func (l *Ledger) record(t Task, out []byte, err error) {
	e := Execution{AttemptID: t.AttemptID, WorkerID: t.WorkerID, Result: out}
	if err != nil {
		e.Err = err.Error()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.runs[t.JobID] = append(l.runs[t.JobID], e)
}

// Executions returns the recorded executions of a job.
func (l *Ledger) Executions(jobID string) []Execution {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]Execution(nil), l.runs[jobID]...)
}

// Total returns the number of recorded executions.
func (l *Ledger) Total() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, r := range l.runs {
		n += len(r)
	}
	return n
}
