package consensus

import (
	"testing"

	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// The job gauges must match the job map after any mix of transitions,
// including cancel, retry and dead-lettering.
func TestJobGaugesMatchJobStates(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := metrics.New(reg, "test")
	fsm := NewFSM(m, zap.NewNop())
	m.ObserveCluster(fsm.JobCounts, func() bool { return true })

	assignedJob(t, fsm)
	assignedJob(t, fsm)

	retried := assignedJob(t, fsm) // pending: one failed attempt left it for retry
	require.NoError(t, apply(t, fsm, commandFailJob, failJobPayload{JobID: retried, Attempt: 1, WorkerID: "worker-1", Error: "boom"}))

	cancelled := assignedJob(t, fsm) // in no gauge
	require.NoError(t, apply(t, fsm, commandCancelJob, cancelJobPayload{JobID: cancelled}))

	completed := assignedJob(t, fsm) // in no gauge
	require.NoError(t, apply(t, fsm, commandCompleteJob, completeJobPayload{JobID: completed, Attempt: 1, WorkerID: "worker-1", Result: &job.Result{Success: true}}))

	exhaust(t, fsm, assignedJob(t, fsm)) // dead-lettered

	families, err := reg.Gather()
	require.NoError(t, err)
	got := map[string]float64{}
	for _, f := range families {
		for _, metric := range f.GetMetric() {
			switch {
			case metric.Gauge != nil:
				got[f.GetName()] = metric.GetGauge().GetValue()
			case metric.Counter != nil && len(metric.GetLabel()) == 0:
				got[f.GetName()] = metric.GetCounter().GetValue()
			}
		}
	}
	assert.Equal(t, map[string]float64{
		"test_job_queue_size":      1,
		"test_jobs_assigned":       2,
		"test_jobs_in_dlq":         1,
		"test_dlq_movements_total": 1,
		"test_raft_is_leader":      1,
	}, got)
}

func TestJobDurationIsTheOneTheWorkerReports(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := metrics.New(prometheus.NewRegistry(), "test")
	reg.MustRegister(m.JobDuration)
	fsm := NewFSM(m, zap.NewNop())

	id := assignedJob(t, fsm)
	require.NoError(t, apply(t, fsm, commandCompleteJob, completeJobPayload{JobID: id, Attempt: 1, WorkerID: "worker-1", Result: &job.Result{Success: true, DurationMs: 250}}))

	families, err := reg.Gather()
	require.NoError(t, err)
	h := families[0].GetMetric()[0].GetHistogram()
	assert.Equal(t, uint64(1), h.GetSampleCount())
	assert.Equal(t, 0.25, h.GetSampleSum())
}
