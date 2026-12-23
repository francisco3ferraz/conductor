package consensus_test

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/storage"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// apply runs one command through the FSM the way Raft would and returns the
// FSM's rejection, if any.
func apply(t *testing.T, fsm *consensus.FSM, cmdType string, payload any) error {
	t.Helper()
	p, err := json.Marshal(payload)
	require.NoError(t, err)
	data, err := json.Marshal(consensus.Command{Type: cmdType, Payload: p})
	require.NoError(t, err)
	resp := fsm.Apply(&raft.Log{Data: data})
	if resp == nil {
		return nil
	}
	err, ok := resp.(error)
	require.True(t, ok, "FSM responded with %T, want nil or error", resp)
	return err
}

func registerWorker(t *testing.T, fsm *consensus.FSM, id string) {
	t.Helper()
	require.NoError(t, apply(t, fsm, consensus.CommandRegisterWorker, consensus.RegisterWorkerPayload{
		Worker: &storage.WorkerInfo{ID: id, Address: id + ":9001", MaxConcurrentJobs: 4},
	}))
}

// assignedJob submits a job allowing 3 attempts and assigns it to worker-1.
func assignedJob(t *testing.T, fsm *consensus.FSM) string {
	t.Helper()
	registerWorker(t, fsm, "worker-1")
	j := job.New(job.TypeDataAnalysis, []byte("data"), 5, 3, 0, "node-1")
	require.NoError(t, apply(t, fsm, consensus.CommandSubmitJob, consensus.SubmitJobPayload{Job: j}))
	require.NoError(t, apply(t, fsm, consensus.CommandAssignJob, consensus.AssignJobPayload{JobID: j.ID, WorkerID: "worker-1"}))
	return j.ID
}

func TestCancelledJobIsNotRetried(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)

	require.NoError(t, apply(t, fsm, consensus.CommandCancelJob, consensus.CancelJobPayload{JobID: id}))
	// The worker was running it when the cancel came in and reports a failure.
	assert.Error(t, apply(t, fsm, consensus.CommandFailJob, consensus.FailJobPayload{JobID: id, WorkerID: "worker-1", Error: "context canceled"}))

	j, err := fsm.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusCancelled, j.Status)
	assert.Equal(t, 0, j.RetryCount)
}

func TestLateFailureDoesNotReopenCompletedJob(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)

	require.NoError(t, apply(t, fsm, consensus.CommandCompleteJob, consensus.CompleteJobPayload{JobID: id, WorkerID: "worker-1", Result: job.NewResult([]byte("ok"), time.Second)}))
	assert.Error(t, apply(t, fsm, consensus.CommandFailJob, consensus.FailJobPayload{JobID: id, WorkerID: "worker-1", Error: "timed out"}))

	j, err := fsm.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusCompleted, j.Status)
	assert.Equal(t, 0, j.RetryCount)
}

// exhaust fails a job allowing 3 attempts on its third attempt.
func exhaust(t *testing.T, fsm *consensus.FSM, id string) {
	t.Helper()
	for attempt := 1; attempt <= 3; attempt++ {
		if attempt > 1 {
			require.NoError(t, apply(t, fsm, consensus.CommandAssignJob, consensus.AssignJobPayload{JobID: id, WorkerID: "worker-1"}))
		}
		require.NoError(t, apply(t, fsm, consensus.CommandFailJob, consensus.FailJobPayload{JobID: id, WorkerID: "worker-1", Error: "boom"}))
	}
}

func TestJobEntersDLQOnlyOnLastFailedAttempt(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)

	for attempt := 1; attempt <= 2; attempt++ {
		require.NoError(t, apply(t, fsm, consensus.CommandFailJob, consensus.FailJobPayload{JobID: id, WorkerID: "worker-1", Error: "boom"}))
		j, err := fsm.GetJob(id)
		require.NoError(t, err)
		assert.Equal(t, job.StatusPending, j.Status, "attempt %d", attempt)
		assert.Empty(t, fsm.ListDLQJobs(), "attempt %d", attempt)
		require.NoError(t, apply(t, fsm, consensus.CommandAssignJob, consensus.AssignJobPayload{JobID: id, WorkerID: "worker-1"}))
	}

	require.NoError(t, apply(t, fsm, consensus.CommandFailJob, consensus.FailJobPayload{JobID: id, WorkerID: "worker-1", Error: "boom"}))
	j, err := fsm.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusFailed, j.Status)
	assert.Equal(t, []*job.Job{j}, fsm.ListDLQJobs())
}

func TestRetryFromDLQAfterSnapshotRestore(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)
	exhaust(t, fsm, id)

	snap, err := fsm.CreateSnapshot()
	require.NoError(t, err)
	sink := &mockSnapshotSink{buf: &bytes.Buffer{}}
	require.NoError(t, snap.Persist(sink))
	restored := newFSM()
	require.NoError(t, restored.RestoreFromSnapshot(&mockReadCloser{Reader: bytes.NewReader(sink.buf.Bytes())}))

	require.NoError(t, apply(t, restored, consensus.CommandRetryFromDLQ, consensus.RetryFromDLQPayload{JobID: id}))

	j, err := restored.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusPending, j.Status)
	assert.Equal(t, 0, j.RetryCount)
	assert.Empty(t, restored.ListDLQJobs())
}

// The job moved from worker-1 to worker-2; worker-1's late reports must not
// touch worker-2's attempt.
func reassigned(t *testing.T, fsm *consensus.FSM) string {
	t.Helper()
	id := assignedJob(t, fsm)
	registerWorker(t, fsm, "worker-2")
	require.NoError(t, apply(t, fsm, consensus.CommandUnassignJob, consensus.UnassignJobPayload{JobID: id}))
	require.NoError(t, apply(t, fsm, consensus.CommandAssignJob, consensus.AssignJobPayload{JobID: id, WorkerID: "worker-2"}))
	return id
}

func TestFailureFromPreviousAssigneeIsRejected(t *testing.T) {
	fsm := newFSM()
	id := reassigned(t, fsm)

	assert.Error(t, apply(t, fsm, consensus.CommandFailJob, consensus.FailJobPayload{JobID: id, WorkerID: "worker-1", Error: "lost"}))

	j, err := fsm.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusAssigned, j.Status)
	assert.Equal(t, "worker-2", j.AssignedTo)
	assert.Equal(t, 0, j.RetryCount)
}

func TestCompletionFromPreviousAssigneeIsRejected(t *testing.T) {
	fsm := newFSM()
	id := reassigned(t, fsm)

	assert.Error(t, apply(t, fsm, consensus.CommandCompleteJob, consensus.CompleteJobPayload{JobID: id, WorkerID: "worker-1", Result: job.NewResult([]byte("ok"), time.Second)}))
	j, err := fsm.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusAssigned, j.Status)

	require.NoError(t, apply(t, fsm, consensus.CommandCompleteJob, consensus.CompleteJobPayload{JobID: id, WorkerID: "worker-2", Result: job.NewResult([]byte("ok"), time.Second)}))
	j, err = fsm.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusCompleted, j.Status)
}

func TestStartJobRecordsRunningSinceGivenTime(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)
	at := time.Date(2026, 12, 20, 10, 30, 0, 0, time.UTC)

	assert.Error(t, apply(t, fsm, consensus.CommandStartJob, consensus.StartJobPayload{JobID: id, WorkerID: "worker-2", StartedAt: at}), "not worker-2's job")
	require.NoError(t, apply(t, fsm, consensus.CommandStartJob, consensus.StartJobPayload{JobID: id, WorkerID: "worker-1", StartedAt: at}))
	assert.Error(t, apply(t, fsm, consensus.CommandStartJob, consensus.StartJobPayload{JobID: id, WorkerID: "worker-1", StartedAt: at.Add(time.Minute)}), "already running")

	j, err := fsm.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusRunning, j.Status)
	assert.True(t, at.Equal(j.StartedAt), "StartedAt = %v, want %v", j.StartedAt, at)
}

func TestJobEndTimesComeFromThePayload(t *testing.T) {
	fsm := newFSM()
	at := time.Date(2026, 12, 20, 10, 30, 0, 0, time.UTC)
	completed, failed, cancelled := assignedJob(t, fsm), assignedJob(t, fsm), assignedJob(t, fsm)

	require.NoError(t, apply(t, fsm, consensus.CommandCompleteJob, consensus.CompleteJobPayload{JobID: completed, WorkerID: "worker-1", Result: job.NewResult([]byte("ok"), time.Second), At: at}))
	require.NoError(t, apply(t, fsm, consensus.CommandFailJob, consensus.FailJobPayload{JobID: failed, WorkerID: "worker-1", Error: "boom", At: at.Add(time.Minute)}))
	require.NoError(t, apply(t, fsm, consensus.CommandCancelJob, consensus.CancelJobPayload{JobID: cancelled, At: at.Add(2 * time.Minute)}))

	for id, want := range map[string]time.Time{completed: at, failed: at.Add(time.Minute), cancelled: at.Add(2 * time.Minute)} {
		j, err := fsm.GetJob(id)
		require.NoError(t, err)
		assert.True(t, want.Equal(j.CompletedAt), "job %s: CompletedAt = %v, want %v", j.Status, j.CompletedAt, want)
	}
}

// The leader can die right after any log entry, so the entry that removes a
// worker must also free its jobs: a later entry might never be written.
func TestRemoveWorkerFailsItsJobsInTheSameEntry(t *testing.T) {
	fsm := newFSM()
	at := time.Date(2026, 12, 20, 10, 30, 0, 0, time.UTC)
	earlier := at.Add(-time.Minute)

	assigned, running, completed := assignedJob(t, fsm), assignedJob(t, fsm), assignedJob(t, fsm)
	require.NoError(t, apply(t, fsm, consensus.CommandStartJob, consensus.StartJobPayload{JobID: running, WorkerID: "worker-1", StartedAt: earlier}))
	require.NoError(t, apply(t, fsm, consensus.CommandCompleteJob, consensus.CompleteJobPayload{JobID: completed, WorkerID: "worker-1", Result: job.NewResult([]byte("ok"), time.Second), At: earlier}))
	lastAttempt := assignedJob(t, fsm)
	for range 2 {
		require.NoError(t, apply(t, fsm, consensus.CommandFailJob, consensus.FailJobPayload{JobID: lastAttempt, WorkerID: "worker-1", Error: "boom"}))
		require.NoError(t, apply(t, fsm, consensus.CommandAssignJob, consensus.AssignJobPayload{JobID: lastAttempt, WorkerID: "worker-1"}))
	}
	others := reassigned(t, fsm)

	require.NoError(t, apply(t, fsm, consensus.CommandRemoveWorker, consensus.RemoveWorkerPayload{WorkerID: "worker-1", At: at}))

	workers := fsm.ListWorkers()
	require.Len(t, workers, 1)
	assert.Equal(t, "worker-2", workers[0].ID)

	for _, tc := range []struct {
		name, id   string
		status     job.Status
		assignedTo string
		retries    int
		endedAt    time.Time
	}{
		{"assigned", assigned, job.StatusPending, "", 1, at},
		{"running", running, job.StatusPending, "", 1, at},
		{"on its last attempt", lastAttempt, job.StatusFailed, "worker-1", 3, at},
		{"completed", completed, job.StatusCompleted, "worker-1", 0, earlier},
		{"on another worker", others, job.StatusAssigned, "worker-2", 0, time.Time{}},
	} {
		j, err := fsm.GetJob(tc.id)
		require.NoError(t, err)
		assert.Equal(t, tc.status, j.Status, tc.name)
		assert.Equal(t, tc.assignedTo, j.AssignedTo, tc.name)
		assert.Equal(t, tc.retries, j.RetryCount, tc.name)
		assert.True(t, tc.endedAt.Equal(j.CompletedAt), "%s: CompletedAt = %v, want %v", tc.name, j.CompletedAt, tc.endedAt)
	}
	dlq := fsm.ListDLQJobs()
	require.Len(t, dlq, 1)
	assert.Equal(t, lastAttempt, dlq[0].ID)
}

func TestAssignToRemovedWorkerIsRejected(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)
	require.NoError(t, apply(t, fsm, consensus.CommandUnassignJob, consensus.UnassignJobPayload{JobID: id}))
	require.NoError(t, apply(t, fsm, consensus.CommandRemoveWorker, consensus.RemoveWorkerPayload{WorkerID: "worker-1"}))

	assert.Error(t, apply(t, fsm, consensus.CommandAssignJob, consensus.AssignJobPayload{JobID: id, WorkerID: "worker-1"}))

	j, err := fsm.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusPending, j.Status)
	assert.Equal(t, "", j.AssignedTo)
}

func TestCancellingAgainLeavesTheJobUnchanged(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)
	at := time.Date(2026, 12, 20, 10, 30, 0, 0, time.UTC)
	require.NoError(t, apply(t, fsm, consensus.CommandCancelJob, consensus.CancelJobPayload{JobID: id, At: at}))
	first, err := fsm.GetJob(id)
	require.NoError(t, err)

	require.NoError(t, apply(t, fsm, consensus.CommandCancelJob, consensus.CancelJobPayload{JobID: id, At: at.Add(time.Hour)}))

	second, err := fsm.GetJob(id)
	require.NoError(t, err)
	assert.True(t, at.Equal(second.CompletedAt), "CompletedAt = %v, want %v", second.CompletedAt, at)
	assert.Equal(t, first, second)
}

func TestCancelCompletedJobIsRejected(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)
	require.NoError(t, apply(t, fsm, consensus.CommandCompleteJob, consensus.CompleteJobPayload{JobID: id, WorkerID: "worker-1", Result: job.NewResult([]byte("ok"), time.Second)}))

	assert.Error(t, apply(t, fsm, consensus.CommandCancelJob, consensus.CancelJobPayload{JobID: id}))

	j, err := fsm.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusCompleted, j.Status)
}
