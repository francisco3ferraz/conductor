package consensus

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// apply runs one command through the FSM the way Raft would and returns the
// FSM's rejection, if any.
func apply(t *testing.T, fsm *FSM, cmdType string, payload any) error {
	t.Helper()
	p, err := json.Marshal(payload)
	require.NoError(t, err)
	data, err := json.Marshal(command{Type: cmdType, Payload: p})
	require.NoError(t, err)
	err, _ = fsm.Apply(&raft.Log{Data: data}).(error)
	return err
}

func registerWorker(t *testing.T, fsm *FSM, id string) {
	t.Helper()
	require.NoError(t, apply(t, fsm, commandRegisterWorker, registerWorkerPayload{
		Worker: &WorkerInfo{ID: id, Address: id + ":9001", MaxConcurrentJobs: 4},
	}))
}

// assignedJob submits a job allowing 3 attempts and assigns it to worker-1.
func assignedJob(t *testing.T, fsm *FSM) string {
	t.Helper()
	registerWorker(t, fsm, "worker-1")
	j := job.New(job.TypeDataAnalysis, []byte("data"), 5, 3, 0, "node-1")
	require.NoError(t, apply(t, fsm, commandSubmitJob, submitJobPayload{Job: j}))
	require.NoError(t, apply(t, fsm, commandAssignJob, assignJobPayload{JobID: j.ID, WorkerID: "worker-1"}))
	return j.ID
}

func TestCancelledJobIsNotRetried(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)

	require.NoError(t, apply(t, fsm, commandCancelJob, cancelJobPayload{JobID: id}))
	// The worker was running it when the cancel came in and reports a failure.
	assert.Error(t, apply(t, fsm, commandFailJob, failJobPayload{JobID: id, Attempt: 1, WorkerID: "worker-1", Error: "context canceled"}))

	j, err := fsm.Job(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusCancelled, j.Status)
	assert.Equal(t, 0, j.FailedAttempts)
}

func TestLateFailureDoesNotReopenCompletedJob(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)

	require.NoError(t, apply(t, fsm, commandCompleteJob, completeJobPayload{JobID: id, Attempt: 1, WorkerID: "worker-1", Result: job.NewResult([]byte("ok"), time.Second)}))
	assert.Error(t, apply(t, fsm, commandFailJob, failJobPayload{JobID: id, Attempt: 1, WorkerID: "worker-1", Error: "timed out"}))

	j, err := fsm.Job(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusCompleted, j.Status)
	assert.Equal(t, 0, j.FailedAttempts)
}

// exhaust fails an assigned job that allows 3 failures until it is dead-lettered.
func exhaust(t *testing.T, fsm *FSM, id string) {
	t.Helper()
	j, err := fsm.Job(id)
	require.NoError(t, err)
	for i := range int64(3) {
		if i > 0 {
			require.NoError(t, apply(t, fsm, commandAssignJob, assignJobPayload{JobID: id, WorkerID: "worker-1"}))
		}
		require.NoError(t, apply(t, fsm, commandFailJob, failJobPayload{JobID: id, Attempt: j.Attempt + i, WorkerID: "worker-1", Error: "boom"}))
	}
}

func TestJobEntersDLQOnlyOnLastFailedAttempt(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)

	for attempt := int64(1); attempt <= 2; attempt++ {
		require.NoError(t, apply(t, fsm, commandFailJob, failJobPayload{JobID: id, Attempt: attempt, WorkerID: "worker-1", Error: "boom"}))
		j, err := fsm.Job(id)
		require.NoError(t, err)
		assert.Equal(t, job.StatusPending, j.Status, "attempt %d", attempt)
		assert.Empty(t, fsm.ListDLQJobs(), "attempt %d", attempt)
		require.NoError(t, apply(t, fsm, commandAssignJob, assignJobPayload{JobID: id, WorkerID: "worker-1"}))
	}

	require.NoError(t, apply(t, fsm, commandFailJob, failJobPayload{JobID: id, Attempt: 3, WorkerID: "worker-1", Error: "boom"}))
	j, err := fsm.Job(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusFailed, j.Status)
	assert.Equal(t, []*job.Job{j}, fsm.ListDLQJobs())
}

func TestRetryFromDLQAfterSnapshotRestore(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)
	exhaust(t, fsm, id)

	snap, err := fsm.Snapshot()
	require.NoError(t, err)
	sink := &mockSnapshotSink{buf: &bytes.Buffer{}}
	require.NoError(t, snap.Persist(sink))
	restored := newFSM()
	require.NoError(t, restored.Restore(&mockReadCloser{Reader: bytes.NewReader(sink.buf.Bytes())}))

	require.NoError(t, apply(t, restored, commandRetryFromDLQ, retryFromDLQPayload{JobID: id}))

	j, err := restored.Job(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusPending, j.Status)
	assert.Equal(t, 0, j.FailedAttempts)
	assert.Empty(t, restored.ListDLQJobs())
}

// The job moved from worker-1 to worker-2; worker-1's late reports must not
// touch worker-2's attempt.
func reassigned(t *testing.T, fsm *FSM) string {
	t.Helper()
	id := assignedJob(t, fsm)
	registerWorker(t, fsm, "worker-2")
	require.NoError(t, apply(t, fsm, commandUnassignJob, unassignJobPayload{JobID: id, Attempt: 1}))
	require.NoError(t, apply(t, fsm, commandAssignJob, assignJobPayload{JobID: id, WorkerID: "worker-2"}))
	return id
}

func TestFailureFromPreviousAssigneeIsRejected(t *testing.T) {
	fsm := newFSM()
	id := reassigned(t, fsm)

	assert.Error(t, apply(t, fsm, commandFailJob, failJobPayload{JobID: id, Attempt: 1, WorkerID: "worker-1", Error: "lost"}))

	j, err := fsm.Job(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusAssigned, j.Status)
	assert.Equal(t, "worker-2", j.AssignedTo)
	assert.Equal(t, 0, j.FailedAttempts)
}

func TestCompletionFromPreviousAssigneeIsRejected(t *testing.T) {
	fsm := newFSM()
	id := reassigned(t, fsm)

	assert.Error(t, apply(t, fsm, commandCompleteJob, completeJobPayload{JobID: id, Attempt: 1, WorkerID: "worker-1", Result: job.NewResult([]byte("ok"), time.Second)}))
	j, err := fsm.Job(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusAssigned, j.Status)

	require.NoError(t, apply(t, fsm, commandCompleteJob, completeJobPayload{JobID: id, Attempt: 2, WorkerID: "worker-2", Result: job.NewResult([]byte("ok"), time.Second)}))
	j, err = fsm.Job(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusCompleted, j.Status)
}

// Attempt 1 was taken back and worker-1 was given the job again, so only the
// attempt number tells its late reports from those of attempt 2.
func TestReportsFromAnEarlierAttemptOnTheSameWorkerAreRejected(t *testing.T) {
	at := time.Date(2026, 12, 20, 10, 30, 0, 0, time.UTC)
	for _, running := range []bool{false, true} {
		fsm := newFSM()
		id := assignedJob(t, fsm)
		require.NoError(t, apply(t, fsm, commandUnassignJob, unassignJobPayload{JobID: id, Attempt: 1}))
		require.NoError(t, apply(t, fsm, commandAssignJob, assignJobPayload{JobID: id, WorkerID: "worker-1"}))
		if running {
			require.NoError(t, apply(t, fsm, commandStartJob, startJobPayload{JobID: id, Attempt: 2, WorkerID: "worker-1", StartedAt: at}))
		}
		before, err := fsm.Job(id)
		require.NoError(t, err)

		for cmd, payload := range map[string]any{
			commandStartJob:    startJobPayload{JobID: id, Attempt: 1, WorkerID: "worker-1", StartedAt: at.Add(time.Minute)},
			commandCompleteJob: completeJobPayload{JobID: id, Attempt: 1, WorkerID: "worker-1", Result: job.NewResult([]byte("late"), time.Second)},
			commandFailJob:     failJobPayload{JobID: id, Attempt: 1, WorkerID: "worker-1", Error: "late"},
			commandUnassignJob: unassignJobPayload{JobID: id, Attempt: 1},
		} {
			assert.ErrorContains(t, apply(t, fsm, cmd, payload), "is on attempt 2, not 1", "%s, running %t", cmd, running)
			after, err := fsm.Job(id)
			require.NoError(t, err)
			assert.Equal(t, before, after, "%s, running %t", cmd, running)
		}
	}
}

func TestAttemptOnlyGoesUp(t *testing.T) {
	fsm := newFSM()
	attempt := func(id string) int64 {
		j, err := fsm.Job(id)
		require.NoError(t, err)
		return j.Attempt
	}
	assign := func(id string) {
		require.NoError(t, apply(t, fsm, commandAssignJob, assignJobPayload{JobID: id, WorkerID: "worker-1"}))
	}

	id := assignedJob(t, fsm)
	assert.Equal(t, int64(1), attempt(id))

	require.NoError(t, apply(t, fsm, commandUnassignJob, unassignJobPayload{JobID: id, Attempt: 1}))
	assert.Equal(t, int64(1), attempt(id), "unassigned")
	assign(id)
	assert.Equal(t, int64(2), attempt(id))

	exhaust(t, fsm, id) // attempts 2, 3 and 4 fail
	require.NoError(t, apply(t, fsm, commandRetryFromDLQ, retryFromDLQPayload{JobID: id}))
	assert.Equal(t, int64(4), attempt(id), "retried from the dead letter queue")

	snap, err := fsm.Snapshot()
	require.NoError(t, err)
	sink := &mockSnapshotSink{buf: &bytes.Buffer{}}
	require.NoError(t, snap.Persist(sink))
	fsm = newFSM()
	require.NoError(t, fsm.Restore(&mockReadCloser{Reader: bytes.NewReader(sink.buf.Bytes())}))
	assign(id)
	assert.Equal(t, int64(5), attempt(id), "assigned after restoring a snapshot")
}

func TestDeleteOldJobsKeepsEverythingStillNeeded(t *testing.T) {
	fsm := newFSM()
	cutoff := time.Date(2026, 12, 20, 10, 30, 0, 0, time.UTC)
	complete := func(at time.Time) string {
		id := assignedJob(t, fsm)
		require.NoError(t, apply(t, fsm, commandCompleteJob, completeJobPayload{JobID: id, Attempt: 1, WorkerID: "worker-1", Result: &job.Result{Success: true}, At: at}))
		return id
	}
	cancel := func(at time.Time) string {
		id := assignedJob(t, fsm)
		require.NoError(t, apply(t, fsm, commandCancelJob, cancelJobPayload{JobID: id, At: at}))
		return id
	}
	old := []string{complete(cutoff), cancel(cutoff)}

	// Its failed attempt ended long ago, but the job is waiting for another.
	retrying := assignedJob(t, fsm)
	require.NoError(t, apply(t, fsm, commandFailJob, failJobPayload{JobID: retrying, Attempt: 1, WorkerID: "worker-1", Error: "boom", At: cutoff.Add(-time.Hour)}))
	dead := assignedJob(t, fsm)
	exhaust(t, fsm, dead)
	kept := []string{complete(cutoff.Add(time.Nanosecond)), cancel(cutoff.Add(time.Nanosecond)), assignedJob(t, fsm), retrying, dead}

	require.NoError(t, apply(t, fsm, commandDeleteOldJobs, deleteOldJobsPayload{EndedBy: cutoff}))

	for _, id := range old {
		_, err := fsm.Job(id)
		assert.ErrorIs(t, err, ErrNotFound)
	}
	var left []string
	for _, j := range fsm.ListJobs() {
		left = append(left, j.ID)
	}
	assert.ElementsMatch(t, kept, left)
	require.NoError(t, apply(t, fsm, commandRetryFromDLQ, retryFromDLQPayload{JobID: dead}))
}

func TestUnassignRejectsAJobThatIsRunning(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)
	require.NoError(t, apply(t, fsm, commandStartJob, startJobPayload{JobID: id, Attempt: 1, WorkerID: "worker-1", StartedAt: time.Now()}))
	before, err := fsm.Job(id)
	require.NoError(t, err)

	assert.EqualError(t, apply(t, fsm, commandUnassignJob, unassignJobPayload{JobID: id, Attempt: 1}), "cannot unassign job "+id+" in status running")

	after, err := fsm.Job(id)
	require.NoError(t, err)
	assert.Equal(t, before, after)
}

func TestStartJobRecordsRunningSinceGivenTime(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)
	at := time.Date(2026, 12, 20, 10, 30, 0, 0, time.UTC)

	assert.Error(t, apply(t, fsm, commandStartJob, startJobPayload{JobID: id, Attempt: 1, WorkerID: "worker-2", StartedAt: at}), "not worker-2's job")
	require.NoError(t, apply(t, fsm, commandStartJob, startJobPayload{JobID: id, Attempt: 1, WorkerID: "worker-1", StartedAt: at}))
	assert.Error(t, apply(t, fsm, commandStartJob, startJobPayload{JobID: id, Attempt: 1, WorkerID: "worker-1", StartedAt: at.Add(time.Minute)}), "already running")

	j, err := fsm.Job(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusRunning, j.Status)
	assert.True(t, at.Equal(j.StartedAt), "StartedAt = %v, want %v", j.StartedAt, at)
}

func TestJobEndTimesComeFromThePayload(t *testing.T) {
	fsm := newFSM()
	at := time.Date(2026, 12, 20, 10, 30, 0, 0, time.UTC)
	completed, failed, cancelled := assignedJob(t, fsm), assignedJob(t, fsm), assignedJob(t, fsm)

	require.NoError(t, apply(t, fsm, commandCompleteJob, completeJobPayload{JobID: completed, Attempt: 1, WorkerID: "worker-1", Result: job.NewResult([]byte("ok"), time.Second), At: at}))
	require.NoError(t, apply(t, fsm, commandFailJob, failJobPayload{JobID: failed, Attempt: 1, WorkerID: "worker-1", Error: "boom", At: at.Add(time.Minute)}))
	require.NoError(t, apply(t, fsm, commandCancelJob, cancelJobPayload{JobID: cancelled, At: at.Add(2 * time.Minute)}))

	for id, want := range map[string]time.Time{completed: at, failed: at.Add(time.Minute), cancelled: at.Add(2 * time.Minute)} {
		j, err := fsm.Job(id)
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
	require.NoError(t, apply(t, fsm, commandStartJob, startJobPayload{JobID: running, Attempt: 1, WorkerID: "worker-1", StartedAt: earlier}))
	require.NoError(t, apply(t, fsm, commandCompleteJob, completeJobPayload{JobID: completed, Attempt: 1, WorkerID: "worker-1", Result: job.NewResult([]byte("ok"), time.Second), At: earlier}))
	lastAttempt := assignedJob(t, fsm)
	for attempt := range int64(2) {
		require.NoError(t, apply(t, fsm, commandFailJob, failJobPayload{JobID: lastAttempt, Attempt: attempt + 1, WorkerID: "worker-1", Error: "boom"}))
		require.NoError(t, apply(t, fsm, commandAssignJob, assignJobPayload{JobID: lastAttempt, WorkerID: "worker-1"}))
	}
	others := reassigned(t, fsm)

	require.NoError(t, apply(t, fsm, commandRemoveWorker, removeWorkerPayload{WorkerID: "worker-1", At: at}))

	workers := fsm.ListWorkers()
	require.Len(t, workers, 1)
	assert.Equal(t, "worker-2", workers[0].ID)

	for _, tc := range []struct {
		name, id       string
		status         job.Status
		assignedTo     string
		failedAttempts int
		endedAt        time.Time
	}{
		{"assigned", assigned, job.StatusPending, "", 1, at},
		{"running", running, job.StatusPending, "", 1, at},
		{"on its last attempt", lastAttempt, job.StatusFailed, "worker-1", 3, at},
		{"completed", completed, job.StatusCompleted, "worker-1", 0, earlier},
		{"on another worker", others, job.StatusAssigned, "worker-2", 0, time.Time{}},
	} {
		j, err := fsm.Job(tc.id)
		require.NoError(t, err)
		assert.Equal(t, tc.status, j.Status, tc.name)
		assert.Equal(t, tc.assignedTo, j.AssignedTo, tc.name)
		assert.Equal(t, tc.failedAttempts, j.FailedAttempts, tc.name)
		assert.True(t, tc.endedAt.Equal(j.CompletedAt), "%s: CompletedAt = %v, want %v", tc.name, j.CompletedAt, tc.endedAt)
	}
	dlq := fsm.ListDLQJobs()
	require.Len(t, dlq, 1)
	assert.Equal(t, lastAttempt, dlq[0].ID)
}

func TestAssignToRemovedWorkerIsRejected(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)
	require.NoError(t, apply(t, fsm, commandUnassignJob, unassignJobPayload{JobID: id, Attempt: 1}))
	require.NoError(t, apply(t, fsm, commandRemoveWorker, removeWorkerPayload{WorkerID: "worker-1"}))

	assert.Error(t, apply(t, fsm, commandAssignJob, assignJobPayload{JobID: id, WorkerID: "worker-1"}))

	j, err := fsm.Job(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusPending, j.Status)
	assert.Equal(t, "", j.AssignedTo)
}

func TestCancellingAgainLeavesTheJobUnchanged(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)
	at := time.Date(2026, 12, 20, 10, 30, 0, 0, time.UTC)
	require.NoError(t, apply(t, fsm, commandCancelJob, cancelJobPayload{JobID: id, At: at}))
	first, err := fsm.Job(id)
	require.NoError(t, err)

	require.NoError(t, apply(t, fsm, commandCancelJob, cancelJobPayload{JobID: id, At: at.Add(time.Hour)}))

	second, err := fsm.Job(id)
	require.NoError(t, err)
	assert.True(t, at.Equal(second.CompletedAt), "CompletedAt = %v, want %v", second.CompletedAt, at)
	assert.Equal(t, first, second)
}

func TestCancelCompletedJobIsRejected(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)
	require.NoError(t, apply(t, fsm, commandCompleteJob, completeJobPayload{JobID: id, Attempt: 1, WorkerID: "worker-1", Result: job.NewResult([]byte("ok"), time.Second)}))

	assert.Error(t, apply(t, fsm, commandCancelJob, cancelJobPayload{JobID: id}))

	j, err := fsm.Job(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusCompleted, j.Status)
}
