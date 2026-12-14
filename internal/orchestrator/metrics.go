package orchestrator

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds Prometheus collectors for tars-orchestrator.
type Metrics struct {
	registry *prometheus.Registry

	TasksTotal               *prometheus.CounterVec
	TaskDurationSeconds      *prometheus.HistogramVec
	ActiveBrainJobs          prometheus.Gauge
	ActiveHandsClaims        prometheus.Gauge
	HandsClaimDurationSecond *prometheus.HistogramVec
	ChildTasksSpawnedTotal   *prometheus.CounterVec
	ReconcilerErrorsTotal    prometheus.Counter
}

// NewMetrics creates a Metrics instance with an isolated Prometheus registry.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &Metrics{
		registry: reg,
		TasksTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tars_tasks_total",
			Help: "Total number of TARS tasks by profile and status.",
		}, []string{"profile", "status"}),
		TaskDurationSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "tars_task_duration_seconds",
			Help:    "Duration of TARS tasks in seconds by profile and terminal status.",
			Buckets: []float64{1, 5, 15, 30, 60, 120, 300, 600, 900, 1800, 3600},
		}, []string{"profile", "status"}),
		ActiveBrainJobs: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "tars_active_brain_jobs",
			Help: "Current number of active Brain Jobs tracked by tars-orchestrator.",
		}),
		ActiveHandsClaims: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "tars_active_hands_claims",
			Help: "Current number of active Hands claims tracked by tars-orchestrator.",
		}),
		HandsClaimDurationSecond: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "tars_hands_claim_duration_seconds",
			Help:    "Latency in seconds to claim a Hands sandbox from a warm pool.",
			Buckets: []float64{0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120},
		}, []string{"profile"}),
		ChildTasksSpawnedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tars_child_tasks_spawned_total",
			Help: "Total number of child tasks spawned by parent profile and child profile.",
		}, []string{"parent_profile", "child_profile"}),
		ReconcilerErrorsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "tars_reconciler_errors_total",
			Help: "Total number of errors encountered by the orchestrator reconciler loop.",
		}),
	}

	reg.MustRegister(
		m.TasksTotal,
		m.TaskDurationSeconds,
		m.ActiveBrainJobs,
		m.ActiveHandsClaims,
		m.HandsClaimDurationSecond,
		m.ChildTasksSpawnedTotal,
		m.ReconcilerErrorsTotal,
	)

	return m
}

// Handler returns the HTTP handler serving Prometheus metrics.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// metricProfileLabel returns the profile label for task metrics. Tasks can
// only be submitted for existing AgentProfiles, so cardinality is bounded by
// the number of profile CRs.
func metricProfileLabel(profile string) string {
	if profile == "" {
		return DefaultProfileName
	}
	return profile
}
