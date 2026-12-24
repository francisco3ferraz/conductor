// Package metrics defines the Prometheus metrics a master exposes.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Metrics struct {
	JobsTotal    *prometheus.CounterVec
	JobDuration  prometheus.Histogram
	DLQMovements prometheus.Counter

	SchedulingAttempts *prometheus.CounterVec
	SchedulingLatency  prometheus.Histogram

	factory   promauto.Factory
	namespace string
}

func New(reg prometheus.Registerer, namespace string) *Metrics {
	factory := promauto.With(reg)

	return &Metrics{
		JobsTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: namespace,
				Name:      "jobs_total",
				Help:      "Total number of jobs by status",
			},
			[]string{"status"},
		),
		JobDuration: factory.NewHistogram(
			prometheus.HistogramOpts{
				Namespace: namespace,
				Name:      "job_duration_seconds",
				Help:      "How long the request that completed a job took",
				Buckets:   prometheus.DefBuckets,
			},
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
			[]string{"result"},
		),
		SchedulingLatency: factory.NewHistogram(
			prometheus.HistogramOpts{
				Namespace: namespace,
				Name:      "scheduling_latency_seconds",
				Help:      "Time from picking a worker for a job until the worker accepted it",
				Buckets:   []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1},
			},
		),

		factory:   factory,
		namespace: namespace,
	}
}

// ObserveCluster registers gauges that read the node's state when Prometheus
// scrapes.
func (m *Metrics) ObserveCluster(jobCounts func() (pending, assigned, dead int), isLeader func() bool) {
	m.factory.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: m.namespace,
		Name:      "job_queue_size",
		Help:      "Number of pending jobs, including those waiting for a retry",
	}, func() float64 { pending, _, _ := jobCounts(); return float64(pending) })
	m.factory.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: m.namespace,
		Name:      "jobs_assigned",
		Help:      "Number of jobs assigned to a worker",
	}, func() float64 { _, assigned, _ := jobCounts(); return float64(assigned) })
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
