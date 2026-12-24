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
			FirstRetryWait:    5 * time.Second,
			MaxRetryWait:      time.Hour,
			JobRetention:      24 * time.Hour,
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
	j := newJob(5)
	require.NoError(t, s.applier.SubmitJob(j))

	s.schedulePendingJobs(t.Context())

	got, err := fsm.Job(j.ID)
	require.NoError(t, err)
	assert.Equal(t, job.StatusPending, got.Status)
	assert.Equal(t, int64(0), got.Attempt)
}

func TestPendingJobsAreCountedPerHost(t *testing.T) {
	s, _, _ := newLeaderScheduler(t) // with one assigned job for receiver.test
	for _, url := range []string{"https://receiver.test/a", "http://receiver.test/b?c=d", "https://receiver.test:8443/a", "https://other.test/receiver.test"} {
		require.NoError(t, s.applier.SubmitJob(job.New(url, []byte("{}"), 0, 3)))
	}

	all, toHost := s.PendingJobCount("receiver.test")

	assert.Equal(t, 4, all)
	assert.Equal(t, 2, toHost)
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

func TestJobIsSetAsideWhenItsHandlingPanics(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	s.metrics = nil // the loop panics once the job is assigned, when it counts the failed push
	j := newJob(5)
	require.NoError(t, s.applier.SubmitJob(j))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	assert.Panics(t, func() { s.Start(ctx) })

	got, err := fsm.Job(j.ID)
	require.NoError(t, err)
	assert.Equal(t, job.StatusFailed, got.Status)
	assert.Equal(t, int64(1), got.Attempt)
	assert.Equal(t, "the scheduler panicked: runtime error: invalid memory address or nil pointer dereference", got.ErrorMessage)
	assert.Equal(t, []*job.Job{got}, fsm.ListDLQJobs())
}

func TestPendingJobIsSetAsideWhileTheLoadsAreLocked(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	j := newJob(5)
	require.NoError(t, s.applier.SubmitJob(j))

	assert.PanicsWithValue(t, "bad job", func() {
		defer s.setAsideOnPanic(j.ID)
		s.loadsMu.Lock()
		panic("bad job")
	})

	got, err := fsm.Job(j.ID)
	require.NoError(t, err)
	assert.Equal(t, "the scheduler panicked: bad job", got.ErrorMessage)
	assert.Equal(t, []*job.Job{got}, fsm.ListDLQJobs())
}

func TestPanicGoesOnWhenTheJobCannotBeSetAside(t *testing.T) {
	s, _, _ := newLeaderScheduler(t)
	require.NoError(t, s.raftNode.Shutdown())

	assert.PanicsWithValue(t, "bad job", func() {
		defer s.setAsideOnPanic("job-1")
		panic("bad job")
	})
}

func TestPanicOutsideAJobSetsNothingAside(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	j := newJob(5)
	require.NoError(t, s.applier.SubmitJob(j))
	s.fsm = nil // the pass panics when it lists the jobs

	assert.Panics(t, func() { s.schedulePendingJobs(t.Context()) })

	st, _ := status(t, fsm, j.ID)
	assert.Equal(t, job.StatusPending, st)
	assert.Empty(t, fsm.ListDLQJobs())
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
