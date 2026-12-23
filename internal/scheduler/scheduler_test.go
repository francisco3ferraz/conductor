package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/config"
	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testConfig() *config.Config {
	return &config.Config{
		Scheduler: config.SchedulerConfig{
			AssignmentTimeout: 5 * time.Second,
			JobRetention:      24 * time.Hour,
			SchedulingPolicy:  "least-loaded",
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

	got, err := fsm.Job(j.ID)
	require.NoError(t, err)
	assert.Equal(t, job.StatusPending, got.Status)
	assert.Equal(t, int64(0), got.Attempt)
}

func TestOldJobsAreDeletedAfterTheRetentionTime(t *testing.T) {
	s, fsm, id := newLeaderScheduler(t)
	require.NoError(t, s.applier.CompleteJob(job.AttemptID{JobID: id, Attempt: 1}, "worker-1", &job.Result{Success: true}))
	j, err := fsm.Job(id)
	require.NoError(t, err)

	logged := s.raftNode.Stats()["last_log_index"]
	s.deleteOldJobs(j.CompletedAt.Add(24*time.Hour - time.Nanosecond))
	_, err = fsm.Job(id)
	assert.NoError(t, err)
	assert.Equal(t, logged, s.raftNode.Stats()["last_log_index"], "nothing to delete, so nothing is written")

	s.deleteOldJobs(j.CompletedAt.Add(24 * time.Hour))
	_, err = fsm.Job(id)
	assert.ErrorIs(t, err, consensus.ErrNotFound)
}

type panickingPolicy struct{ leastLoaded }

func (panickingPolicy) selectWorker(*job.Job, []*candidate) *candidate { panic("bad job") }

func TestPanicInTheSchedulingLoopIsNotRecovered(t *testing.T) {
	s, _, _ := newLeaderScheduler(t)
	s.policy = panickingPolicy{}
	require.NoError(t, s.applier.SubmitJob(job.New(job.TypeImageProcessing, []byte("x"), 5, 3, 0, "node-1")))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	assert.PanicsWithValue(t, "bad job", func() { s.Start(ctx) })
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
