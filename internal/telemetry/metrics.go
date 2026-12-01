// Package telemetry provides Prometheus metrics, OpenTelemetry tracing hooks and structured slog logging.
package telemetry

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"
)

// Metrics holds every pulse-scheduler collector. Each instance owns its registry so several scheduler and worker
// nodes can run in one process (tests, chaos simulation) without collector collisions.
type Metrics struct {
	Registry *prometheus.Registry

	JobsSubmitted          prometheus.Counter
	JobsSucceeded          prometheus.Counter
	JobsRetried            prometheus.Counter
	JobsDLQ                prometheus.Counter
	StaleFencingRejections prometheus.Counter
	LeaderFailovers        prometheus.Counter
	LeasesReaped           prometheus.Counter
	DispatchLatency        prometheus.Histogram
	IsLeader               prometheus.Gauge

	WorkerTasks      *prometheus.CounterVec
	WorkerLeasesLost prometheus.Counter
	WorkerInFlight   prometheus.Gauge
}

// NewMetrics creates and registers all collectors on a fresh registry.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	f := func(name, help string) prometheus.Counter {
		c := prometheus.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
		reg.MustRegister(c)
		return c
	}
	m := &Metrics{
		Registry:               reg,
		JobsSubmitted:          f("pulse_jobs_submitted_total", "Jobs accepted (idempotent replays excluded)."),
		JobsSucceeded:          f("pulse_jobs_succeeded_total", "Jobs committed as SUCCEEDED."),
		JobsRetried:            f("pulse_jobs_retried_total", "FAILED_RETRYABLE jobs re-queued with backoff."),
		JobsDLQ:                f("pulse_jobs_dlq_total", "Jobs moved to DEAD_LETTER."),
		StaleFencingRejections: f("pulse_stale_fencing_rejections_total", "Store writes rejected because this node's fencing token was stale."),
		LeaderFailovers:        f("pulse_leader_failovers_total", "Leadership acquisitions that superseded a previous leader."),
		LeasesReaped:           f("pulse_leases_reaped_total", "Expired leases reclaimed by the sweeper."),
		WorkerLeasesLost:       f("pulse_worker_leases_lost_total", "Attempts aborted by a worker because their lease was lost."),
	}
	m.DispatchLatency = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "pulse_dispatch_latency_seconds",
		Help:    "Time from a job becoming available to being leased to a worker.",
		Buckets: prometheus.ExponentialBuckets(0.0005, 2, 18),
	})
	m.IsLeader = prometheus.NewGauge(prometheus.GaugeOpts{Name: "pulse_is_leader", Help: "1 while this scheduler holds leadership."})
	m.WorkerTasks = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pulse_worker_tasks_total", Help: "Attempts executed by this worker by reported outcome.",
	}, []string{"outcome"})
	m.WorkerInFlight = prometheus.NewGauge(prometheus.GaugeOpts{Name: "pulse_worker_inflight", Help: "Attempts currently executing."})
	reg.MustRegister(m.DispatchLatency, m.IsLeader, m.WorkerTasks, m.WorkerInFlight)
	return m
}

// RegisterRuntimeCollectors adds Go runtime and process metrics (used by the binaries).
func (m *Metrics) RegisterRuntimeCollectors() {
	m.Registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
}

// Handler serves the registry in the Prometheus exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{Registry: m.Registry})
}

// CounterValue reads the current value of a counter.
func CounterValue(c prometheus.Counter) float64 {
	var d dto.Metric
	if err := c.Write(&d); err != nil {
		return 0
	}
	return d.GetCounter().GetValue()
}

// HistogramCount reads the number of observations of a histogram.
func HistogramCount(h prometheus.Histogram) uint64 {
	var d dto.Metric
	if err := h.Write(&d); err != nil {
		return 0
	}
	return d.GetHistogram().GetSampleCount()
}
