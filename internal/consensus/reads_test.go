package consensus

import (
	"testing"

	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Callers use the jobs they read after the FSM lock is released, while Raft
// goes on applying commands.
func TestReadJobsAreNotChangedByLaterCommands(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)
	exhaust(t, fsm, id)

	got, err := fsm.Job(id)
	require.NoError(t, err)
	reads := map[string]*job.Job{
		"Job":         got,
		"ListJobs":    fsm.ListJobs()[0],
		"ListDLQJobs": fsm.ListDLQJobs()[0],
	}

	require.NoError(t, apply(t, fsm, commandRetryFromDLQ, retryFromDLQPayload{JobID: id}))

	for name, j := range reads {
		assert.Equal(t, job.StatusFailed, j.Status, name)
		assert.Equal(t, 3, j.FailedAttempts, name)
	}
}

// Meaningful only under -race.
func TestJobsCanBeReadWhileCommandsApply(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)
	exhaust(t, fsm, id)

	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			default:
			}
			for _, j := range append(fsm.ListJobs(), fsm.ListDLQJobs()...) {
				_ = j.Status.String() + j.AssignedTo
			}
			if j, err := fsm.Job(id); err == nil {
				_ = j.Status.String() + j.AssignedTo
			}
		}
	}()

	for range 50 {
		require.NoError(t, apply(t, fsm, commandRetryFromDLQ, retryFromDLQPayload{JobID: id}))
		require.NoError(t, apply(t, fsm, commandAssignJob, assignJobPayload{JobID: id, WorkerID: "worker-1"}))
		exhaust(t, fsm, id)
	}
	close(stop)
	<-stopped
}
