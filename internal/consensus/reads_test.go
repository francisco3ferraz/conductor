package consensus_test

import (
	"testing"

	"github.com/francisco3ferraz/conductor/internal/consensus"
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

	got, err := fsm.GetJob(id)
	require.NoError(t, err)
	dead, err := fsm.GetDLQJob(id)
	require.NoError(t, err)
	reads := map[string]*job.Job{
		"GetJob":      got,
		"ListJobs":    fsm.ListJobs()[0],
		"GetDLQJob":   dead,
		"ListDLQJobs": fsm.ListDLQJobs()[0],
	}

	require.NoError(t, apply(t, fsm, consensus.CommandRetryFromDLQ, consensus.RetryFromDLQPayload{JobID: id}))

	for name, j := range reads {
		assert.Equal(t, job.StatusFailed, j.Status, name)
		assert.Equal(t, 3, j.RetryCount, name)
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
			if j, err := fsm.GetJob(id); err == nil {
				_ = j.Status.String() + j.AssignedTo
			}
			if j, err := fsm.GetDLQJob(id); err == nil {
				_ = j.Status.String() + j.AssignedTo
			}
		}
	}()

	for range 50 {
		require.NoError(t, apply(t, fsm, consensus.CommandRetryFromDLQ, consensus.RetryFromDLQPayload{JobID: id}))
		require.NoError(t, apply(t, fsm, consensus.CommandAssignJob, consensus.AssignJobPayload{JobID: id, WorkerID: "worker-1"}))
		exhaust(t, fsm, id)
	}
	close(stop)
	<-stopped
}
