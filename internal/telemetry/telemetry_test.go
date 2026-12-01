package telemetry_test

import (
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/imoudgil/pulse-scheduler/internal/telemetry"
)

// TestMetricNamesExposed pins the public metric contract scraped by dashboards and the chaos driver.
func TestMetricNamesExposed(t *testing.T) {
	m := telemetry.NewMetrics()
	m.JobsSubmitted.Inc()
	m.StaleFencingRejections.Add(2)
	m.DispatchLatency.Observe(0.01)
	m.WorkerTasks.WithLabelValues("OUTCOME_SUCCEEDED").Inc()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	body, _ := io.ReadAll(rec.Body)
	for _, name := range []string{
		"pulse_jobs_submitted_total 1", "pulse_jobs_succeeded_total", "pulse_jobs_retried_total", "pulse_jobs_dlq_total",
		"pulse_stale_fencing_rejections_total 2", "pulse_leader_failovers_total", "pulse_dispatch_latency_seconds_bucket",
		"pulse_dispatch_latency_seconds_count 1", "pulse_is_leader", "pulse_leases_reaped_total",
		`pulse_worker_tasks_total{outcome="OUTCOME_SUCCEEDED"} 1`,
	} {
		if !strings.Contains(string(body), name) {
			t.Errorf("metrics exposition missing %q", name)
		}
	}
	if telemetry.CounterValue(m.StaleFencingRejections) != 2 || telemetry.HistogramCount(m.DispatchLatency) != 1 {
		t.Error("value helpers disagree with the registry")
	}
}
