package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The time to free a silent worker's jobs must not grow with how many it held.
func TestSilentWorkerJobsAreAllFreedTogether(t *testing.T) {
	s, fsm, first := newLeaderScheduler(t)
	s.cfg.Worker.HeartbeatTimeout = time.Second
	ids := []string{first}
	for range 3 {
		j := job.New(job.TypeImageProcessing, []byte("x"), 5, 3, 0, "node-1")
		require.NoError(t, s.applier.SubmitJob(j))
		_, err := s.applier.AssignJob(j.ID, "worker-1")
		require.NoError(t, err)
		ids = append(ids, j.ID)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Start(ctx)

	// The 1s timeout runs from the first of the 1s checks, so removal is due
	// after 2-3s.
	require.Eventually(t, func() bool { return len(fsm.ListWorkers()) == 0 }, 5*time.Second, 20*time.Millisecond)
	for _, id := range ids {
		st, _ := status(t, fsm, id)
		assert.Equal(t, job.StatusPending, st)
	}
}

func TestHeartbeatKeepsWorkerRegistered(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	s.removeSilentWorkers(time.Now().Add(-9 * time.Second)) // starts both timeouts

	s.RecordWorkerHeartbeat("worker-1", 0, nil, nil)
	s.removeSilentWorkers(time.Now().Add(2 * time.Second))

	workers := fsm.ListWorkers()
	require.Len(t, workers, 1)
	assert.Equal(t, "worker-1", workers[0].ID)
}

func TestFullWorkerIsNotAvailable(t *testing.T) {
	s, _, _ := newLeaderScheduler(t) // both workers have 10 slots
	s.RecordWorkerHeartbeat("worker-1", 10, nil, nil)
	s.RecordWorkerHeartbeat("worker-2", 9, nil, nil)

	available := s.availableWorkers()

	require.Len(t, available, 1)
	assert.Equal(t, "worker-2", available[0].ID)
	assert.Equal(t, 9, available[0].ActiveJobs)
}

func TestWorkerLoadIsKnownOnlyToTheLeader(t *testing.T) {
	s, _, _ := newLeaderScheduler(t)
	before := time.Now()
	s.RecordWorkerHeartbeat("worker-1", 3, nil, nil)
	after := time.Now()

	active, heartbeat, ok := s.WorkerLoad("worker-1")
	assert.True(t, ok)
	assert.Equal(t, 3, active)
	assert.False(t, heartbeat.Before(before) || heartbeat.After(after), "heartbeat %v outside [%v, %v]", heartbeat, before, after)

	require.NoError(t, s.raftNode.Shutdown())
	_, _, ok = s.WorkerLoad("worker-1")
	assert.False(t, ok)
}
