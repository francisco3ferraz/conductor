package consensus_test

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/job"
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

// assignedJob submits a job allowing 3 attempts and assigns it to worker-1.
func assignedJob(t *testing.T, fsm *consensus.FSM) string {
	t.Helper()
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
	assert.Error(t, apply(t, fsm, consensus.CommandFailJob, consensus.FailJobPayload{JobID: id, Error: "context canceled"}))

	j, err := fsm.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusCancelled, j.Status)
	assert.Equal(t, 0, j.RetryCount)
}

func TestLateFailureDoesNotReopenCompletedJob(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)

	require.NoError(t, apply(t, fsm, consensus.CommandCompleteJob, consensus.CompleteJobPayload{JobID: id, Result: job.NewResult([]byte("ok"), time.Second)}))
	assert.Error(t, apply(t, fsm, consensus.CommandFailJob, consensus.FailJobPayload{JobID: id, Error: "timed out"}))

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
		require.NoError(t, apply(t, fsm, consensus.CommandFailJob, consensus.FailJobPayload{JobID: id, Error: "boom"}))
	}
}

func TestJobEntersDLQOnlyOnLastFailedAttempt(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)

	for attempt := 1; attempt <= 2; attempt++ {
		require.NoError(t, apply(t, fsm, consensus.CommandFailJob, consensus.FailJobPayload{JobID: id, Error: "boom"}))
		j, err := fsm.GetJob(id)
		require.NoError(t, err)
		assert.Equal(t, job.StatusPending, j.Status, "attempt %d", attempt)
		assert.Empty(t, fsm.ListDLQJobs(), "attempt %d", attempt)
		require.NoError(t, apply(t, fsm, consensus.CommandAssignJob, consensus.AssignJobPayload{JobID: id, WorkerID: "worker-1"}))
	}

	require.NoError(t, apply(t, fsm, consensus.CommandFailJob, consensus.FailJobPayload{JobID: id, Error: "boom"}))
	j, err := fsm.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusFailed, j.Status)
	dlq, err := fsm.GetDLQJob(id)
	require.NoError(t, err)
	assert.Same(t, j, dlq)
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

func TestCancelCompletedJobIsRejected(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)
	require.NoError(t, apply(t, fsm, consensus.CommandCompleteJob, consensus.CompleteJobPayload{JobID: id, Result: job.NewResult([]byte("ok"), time.Second)}))

	assert.Error(t, apply(t, fsm, consensus.CommandCancelJob, consensus.CancelJobPayload{JobID: id}))

	j, err := fsm.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusCompleted, j.Status)
}
