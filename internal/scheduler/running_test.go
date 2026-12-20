package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/failover"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHeartbeatRecordsRunningJobs(t *testing.T) {
	s, fsm, id := newLeaderScheduler(t)

	s.RecordWorkerHeartbeat("worker-2", &failover.WorkerStats{}, []string{id}, []string{id})
	st, _ := status(t, fsm, id)
	assert.Equal(t, job.StatusAssigned, st, "worker-2 does not own the job")

	before := time.Now()
	s.RecordWorkerHeartbeat("worker-1", &failover.WorkerStats{}, []string{id}, []string{id})
	after := time.Now()

	j, err := fsm.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusRunning, j.Status)
	assert.False(t, j.StartedAt.Before(before) || j.StartedAt.After(after), "StartedAt %v outside [%v, %v]", j.StartedAt, before, after)

	// Later heartbeats keep listing it; the start time must not move.
	started := j.StartedAt
	s.RecordWorkerHeartbeat("worker-1", &failover.WorkerStats{}, []string{id}, []string{id})
	j, err = fsm.GetJob(id)
	require.NoError(t, err)
	assert.True(t, started.Equal(j.StartedAt))
}

func TestReconcileFailsRunningJobTheWorkerLost(t *testing.T) {
	s, fsm, id := newLeaderScheduler(t)
	t0 := time.Now()
	require.NoError(t, s.applier.StartJob(id, "worker-1", t0))

	s.reconcileAssignments("worker-1", nil, t0)
	s.reconcileAssignments("worker-1", nil, t0.Add(11*time.Second))

	j, err := fsm.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusPending, j.Status)
	assert.Equal(t, 1, j.RetryCount, "the lost run counts as a failed attempt")
}

func TestRunningJobPastItsTimeoutIsFailed(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	j := job.New(job.TypeImageProcessing, []byte("x"), 5, 3, 1, "node-1") // 1s timeout
	require.NoError(t, s.applier.SubmitJob(j))
	require.NoError(t, s.applier.AssignJob(j.ID, "worker-1"))
	require.NoError(t, s.applier.StartJob(j.ID, "worker-1", time.Now().Add(-2*time.Second)))

	s.checkJobTimeouts(context.Background())

	got, err := fsm.GetJob(j.ID)
	require.NoError(t, err)
	assert.Equal(t, job.StatusPending, got.Status)
	assert.Equal(t, 1, got.RetryCount)
	assert.Equal(t, "job timed out after 1s", got.ErrorMessage)
}
