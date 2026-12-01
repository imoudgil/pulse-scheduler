package store_test

import (
	"testing"

	"go.uber.org/goleak"

	"github.com/imoudgil/pulse-scheduler/internal/model"
	"github.com/imoudgil/pulse-scheduler/internal/store"
	"github.com/imoudgil/pulse-scheduler/internal/store/storetest"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// TestFSMLegalityMatrix checks every (from, to) pair of the job state machine against the explicit expected table.
func TestFSMLegalityMatrix(t *testing.T) {
	P, L, R, S, F, D, C := model.StatusPending, model.StatusLeased, model.StatusRunning, model.StatusSucceeded,
		model.StatusFailedRetryable, model.StatusDeadLetter, model.StatusCancelled
	legal := map[[2]model.JobStatus]bool{
		{P, L}: true, {P, C}: true,
		{L, R}: true, {L, F}: true, {L, C}: true,
		{R, S}: true, {R, F}: true, {R, C}: true,
		{F, P}: true, {F, D}: true, {F, C}: true,
	}
	checked := 0
	for _, from := range model.AllStatuses {
		for _, to := range model.AllStatuses {
			want := legal[[2]model.JobStatus{from, to}]
			if got := model.CanTransition(from, to); got != want {
				t.Errorf("CanTransition(%s, %s) = %v, want %v", from, to, got, want)
			}
			if err := model.ValidateTransition(from, to); (err == nil) != want {
				t.Errorf("ValidateTransition(%s, %s) = %v, want legal=%v", from, to, err, want)
			}
			checked++
		}
		if from.IsTerminal() {
			for _, to := range model.AllStatuses {
				if model.CanTransition(from, to) {
					t.Errorf("terminal state %s must have no outgoing edge (found %s)", from, to)
				}
			}
		}
	}
	if checked != 49 {
		t.Fatalf("matrix incomplete: %d cells", checked)
	}
	if err := model.ValidateTransition("BOGUS", model.StatusPending); err == nil {
		t.Error("unknown states must be rejected")
	}
	if err := model.ValidatePath(R, F, D); err != nil {
		t.Errorf("RUNNING→FAILED_RETRYABLE→DEAD_LETTER must be legal: %v", err)
	}
	if err := model.ValidatePath(R, D); err == nil {
		t.Error("RUNNING→DEAD_LETTER must require the FAILED_RETRYABLE hop")
	}
}

func TestMemoryConformance(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.Store {
		m := store.NewMemory()
		// Audit: whatever a subtest did, no job may ever have entered a terminal state twice.
		t.Cleanup(func() {
			for id, n := range m.TerminalCommits() {
				if n != 1 {
					t.Errorf("job %s committed %d times", id, n)
				}
			}
		})
		return m
	})
}
