package scheduler

import (
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/config"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testConfig() *config.Config {
	return &config.Config{
		Scheduler: config.SchedulerConfig{
			AssignmentTimeout: 5 * time.Second,
		},
		Worker: config.WorkerConfig{
			HeartbeatTimeout: 10 * time.Second,
		},
		Raft: config.RaftConfig{
			BarrierTimeout: 5 * time.Second,
		},
	}
}

func TestJobStaysPendingWhileEveryWorkerIsFull(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	s.loads["worker-1"] = workerLoad{activeJobs: 10}
	s.loads["worker-2"] = workerLoad{activeJobs: 10}
	j := job.New(job.TypeImageProcessing, []byte("x"), 5, 3, 0, "node-1")
	require.NoError(t, s.applier.SubmitJob(j))

	s.schedulePendingJobs(t.Context())

	got, err := fsm.GetJob(j.ID)
	require.NoError(t, err)
	assert.Equal(t, job.StatusPending, got.Status)
	assert.Equal(t, int64(0), got.Attempt)
}

func TestStopEndsTheSchedulingLoop(t *testing.T) {
	s, _, _ := newLeaderScheduler(t)
	ended := make(chan struct{})
	go func() {
		s.Start(t.Context())
		close(ended)
	}()

	s.Stop()

	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return after Stop")
	}
}
