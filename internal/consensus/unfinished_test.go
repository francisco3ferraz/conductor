package consensus

import (
	"bytes"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUnfinishedJobsArePendingOrAssigned(t *testing.T) {
	assigned := map[job.Status]int{job.StatusAssigned: 1}
	pending := map[job.Status]int{job.StatusPending: 1}
	none := map[job.Status]int{}

	for _, tc := range []struct {
		name   string
		change func(t *testing.T, fsm *FSM, id string)
		want   map[job.Status]int
	}{
		{"assigned", func(*testing.T, *FSM, string) {}, assigned},
		{"taken back", func(t *testing.T, fsm *FSM, id string) {
			require.NoError(t, apply(t, fsm, commandUnassignJob, unassignJobPayload{JobID: id, Attempt: 1}))
		}, pending},
		{"failed once", func(t *testing.T, fsm *FSM, id string) {
			require.NoError(t, apply(t, fsm, commandFailJob, failJobPayload{JobID: id, Attempt: 1, WorkerID: "worker-1"}))
		}, pending},
		{"worker removed", func(t *testing.T, fsm *FSM, _ string) {
			require.NoError(t, apply(t, fsm, commandRemoveWorker, removeWorkerPayload{WorkerID: "worker-1"}))
		}, pending},
		{"completed", func(t *testing.T, fsm *FSM, id string) {
			require.NoError(t, apply(t, fsm, commandCompleteJob, completeJobPayload{JobID: id, Attempt: 1, WorkerID: "worker-1", Result: &job.Result{Success: true}}))
		}, none},
		{"cancelled", func(t *testing.T, fsm *FSM, id string) {
			require.NoError(t, apply(t, fsm, commandCancelJob, cancelJobPayload{JobID: id}))
		}, none},
		{"dead-lettered", exhaust, none},
		{"set aside", func(t *testing.T, fsm *FSM, id string) {
			require.NoError(t, apply(t, fsm, commandSetAsideJob, setAsideJobPayload{JobID: id}))
		}, none},
		{"retried from the dead letter queue", func(t *testing.T, fsm *FSM, id string) {
			exhaust(t, fsm, id)
			require.NoError(t, apply(t, fsm, commandRetryFromDLQ, retryFromDLQPayload{JobID: id}))
		}, pending},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fsm := newFSM()
			tc.change(t, fsm, assignedJob(t, fsm))
			assert.Equal(t, tc.want, unfinishedByStatus(fsm))

			snapshot, err := fsm.Snapshot()
			require.NoError(t, err)
			sink := &mockSnapshotSink{buf: &bytes.Buffer{}}
			require.NoError(t, snapshot.Persist(sink))
			restored := newFSM()
			require.NoError(t, restored.Restore(&mockReadCloser{Reader: bytes.NewReader(sink.buf.Bytes())}))
			assert.Equal(t, tc.want, unfinishedByStatus(restored), "after a restore")
		})
	}
}

func unfinishedByStatus(fsm *FSM) map[job.Status]int {
	n := make(map[job.Status]int)
	for _, j := range fsm.UnfinishedJobs() {
		n[j.Status]++
	}
	return n
}

// A restore must keep one copy of each job, or later commands would change only
// one of them.
func TestRestoredUnfinishedJobFollowsLaterCommands(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)
	snapshot, err := fsm.Snapshot()
	require.NoError(t, err)
	sink := &mockSnapshotSink{buf: &bytes.Buffer{}}
	require.NoError(t, snapshot.Persist(sink))
	restored := newFSM()
	require.NoError(t, restored.Restore(&mockReadCloser{Reader: bytes.NewReader(sink.buf.Bytes())}))

	due := time.Date(2026, 12, 24, 14, 0, 0, 0, time.UTC)
	require.NoError(t, apply(t, restored, commandFailJob, failJobPayload{JobID: id, Attempt: 1, WorkerID: "worker-1", DueAt: due}))

	unfinished := restored.UnfinishedJobs()
	require.Len(t, unfinished, 1)
	assert.Equal(t, job.StatusPending, unfinished[0].Status)
	assert.Equal(t, due, unfinished[0].DueAt)
}
