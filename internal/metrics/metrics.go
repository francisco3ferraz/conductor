package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Metrics struct {
	JobsTotal    *prometheus.CounterVec
	JobDuration  *prometheus.HistogramVec
	DLQMovements prometheus.Counter

	SchedulingAttempts *prometheus.CounterVec
	SchedulingLatency  prometheus.Histogram
	AssignmentFailures *prometheus.CounterVec

	factory   promauto.Factory
	namespace string
}

func NewMetrics(namespace string) *Metrics {
	return NewMetricsWithRegistry(prometheus.DefaultRegisterer, namespace)
}

func NewMetricsWithRegistry(reg prometheus.Registerer, namespace string) *Metrics {
	factory := promauto.With(reg)

	m := &Metrics{
		JobsTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: namespace,
				Name:      "jobs_total",
				Help:      "Total number of jobs by type and status",
			},
			[]string{"type", "status"},
		),
		JobDuration: factory.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: namespace,
				Name:      "job_duration_seconds",
				Help:      "Job execution duration in seconds",
				Buckets:   prometheus.DefBuckets,
			},
			[]string{"type", "status"},
		),
		DLQMovements: factory.NewCounter(
			prometheus.CounterOpts{
				Namespace: namespace,
				Name:      "dlq_movements_total",
				Help:      "Total number of jobs moved to dead letter queue",
			},
		),

		SchedulingAttempts: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: namespace,
				Name:      "scheduling_attempts_total",
				Help:      "Total number of scheduling attempts",
			},
			[]string{"policy", "result"},
		),
		SchedulingLatency: factory.NewHistogram(
			prometheus.HistogramOpts{
				Namespace: namespace,
				Name:      "scheduling_latency_seconds",
				Help:      "Time taken to schedule a job",
				Buckets:   []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1},
			},
		),
		AssignmentFailures: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: namespace,
				Name:      "assignment_failures_total",
				Help:      "Total number of job assignment failures",
			},
			[]string{"reason"},
		),

		factory:   factory,
		namespace: namespace,
	}

	return m
}

// ObserveCluster registers gauges that read the node's state when Prometheus
// scrapes. A hand-kept gauge would drift with every transition it missed.
func (m *Metrics) ObserveCluster(jobCounts func() (pending, active, dead int), isLeader func() bool) {
	m.factory.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: m.namespace,
		Name:      "job_queue_size",
		Help:      "Number of jobs waiting to be assigned",
	}, func() float64 { pending, _, _ := jobCounts(); return float64(pending) })
	m.factory.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: m.namespace,
		Name:      "jobs_active",
		Help:      "Number of jobs assigned to a worker or running",
	}, func() float64 { _, active, _ := jobCounts(); return float64(active) })
	m.factory.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: m.namespace,
		Name:      "jobs_in_dlq",
		Help:      "Number of jobs in the dead letter queue",
	}, func() float64 { _, _, dead := jobCounts(); return float64(dead) })
	m.factory.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: m.namespace,
		Name:      "raft_is_leader",
		Help:      "Whether this node is the Raft leader (1) or not (0)",
	}, func() float64 {
		if isLeader() {
			return 1
		}
		return 0
	})
}

func (m *Metrics) UpdateJobMetrics(jobType, status string, duration float64) {
	m.JobsTotal.WithLabelValues(jobType, status).Inc()
	if duration > 0 {
		m.JobDuration.WithLabelValues(jobType, status).Observe(duration)
	}
}

func (m *Metrics) RecordSchedulingAttempt(policy, result string, latency float64) {
	m.SchedulingAttempts.WithLabelValues(policy, result).Inc()
	m.SchedulingLatency.Observe(latency)
}
