package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHeartbeatRecordsRunningJobs(t *testing.T) {
	s, fsm, id := newLeaderScheduler(t)

	s.RecordWorkerHeartbeat("worker-2", 1, attempts(id, 1), attempts(id, 1))
	st, _ := status(t, fsm, id)
	assert.Equal(t, job.StatusAssigned, st, "worker-2 does not own the job")

	before := time.Now()
	s.RecordWorkerHeartbeat("worker-1", 1, attempts(id, 1), attempts(id, 1))
	after := time.Now()

	j, err := fsm.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusRunning, j.Status)
	assert.False(t, j.StartedAt.Before(before) || j.StartedAt.After(after), "StartedAt %v outside [%v, %v]", j.StartedAt, before, after)

	// Later heartbeats keep listing it; the start time must not move.
	started := j.StartedAt
	s.RecordWorkerHeartbeat("worker-1", 1, attempts(id, 1), attempts(id, 1))
	j, err = fsm.GetJob(id)
	require.NoError(t, err)
	assert.True(t, started.Equal(j.StartedAt))
}

func TestRunningAnEarlierAttemptDoesNotStartTheCurrentOne(t *testing.T) {
	s, fsm, id := newLeaderScheduler(t)
	reassign(t, s, id)

	s.RecordWorkerHeartbeat("worker-1", 1, attempts(id, 1), attempts(id, 1))
	st, _ := status(t, fsm, id)
	assert.Equal(t, job.StatusAssigned, st)

	s.RecordWorkerHeartbeat("worker-1", 1, attempts(id, 2), attempts(id, 2))
	st, _ = status(t, fsm, id)
	assert.Equal(t, job.StatusRunning, st)
}

func TestReconcileFailsRunningJobTheWorkerLost(t *testing.T) {
	s, fsm, id := newLeaderScheduler(t)
	t0 := time.Now()
	require.NoError(t, s.applier.StartJob(job.AttemptID{JobID: id, Attempt: 1}, "worker-1", t0))

	s.reconcileAssignments("worker-1", nil, t0)
	s.reconcileAssignments("worker-1", nil, t0.Add(11*time.Second))

	j, err := fsm.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusPending, j.Status)
	assert.Equal(t, 1, j.RetryCount, "the lost run counts as a failed attempt")
}

// A cancelled worker reports "context canceled" as a failure, and that report
// can reach the master before the worker has even answered the cancel.
func TestTimeoutIsRecordedBeforeTheWorkerReportsFailure(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	j := job.New(job.TypeImageProcessing, []byte("x"), 5, 3, 1, "node-1") // 1s timeout
	var cancelled []job.AttemptID
	var reportErr error
	addr := serveWorker(t, &fakeWorker{onCancel: func(req *proto.WorkerCancelJobRequest) {
		id := job.AttemptID{JobID: req.JobId, Attempt: req.Attempt}
		cancelled = append(cancelled, id)
		reportErr = s.applier.FailJob(id, "worker-1", "context canceled")
	}})
	require.NoError(t, s.RegisterWorker("worker-1", addr, 1))
	require.NoError(t, s.applier.SubmitJob(j))
	assigned, err := s.applier.AssignJob(j.ID, "worker-1")
	require.NoError(t, err)
	require.NoError(t, s.applier.StartJob(assigned.AttemptID(), "worker-1", time.Now().Add(-2*time.Second)))

	s.checkJobTimeouts(context.Background())

	assert.Equal(t, []job.AttemptID{{JobID: j.ID, Attempt: 1}}, cancelled)
	assert.ErrorIs(t, reportErr, consensus.ErrRejected)
	got, err := fsm.GetJob(j.ID)
	require.NoError(t, err)
	assert.Equal(t, job.StatusPending, got.Status)
	assert.Equal(t, 1, got.RetryCount)
	assert.Equal(t, "job timed out after 1s", got.ErrorMessage)
}

func TestRunningJobPastItsTimeoutIsFailed(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	j := job.New(job.TypeImageProcessing, []byte("x"), 5, 3, 1, "node-1") // 1s timeout
	require.NoError(t, s.applier.SubmitJob(j))
	assigned, err := s.applier.AssignJob(j.ID, "worker-1")
	require.NoError(t, err)
	require.NoError(t, s.applier.StartJob(assigned.AttemptID(), "worker-1", time.Now().Add(-2*time.Second)))

	s.checkJobTimeouts(context.Background())

	got, err := fsm.GetJob(j.ID)
	require.NoError(t, err)
	assert.Equal(t, job.StatusPending, got.Status)
	assert.Equal(t, 1, got.RetryCount)
	assert.Equal(t, "job timed out after 1s", got.ErrorMessage)
}
