package scheduler

import (
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func newJob(priority int) *job.Job {
	return job.New("https://receiver.test/hook", []byte("{}"), priority, 3)
}

func TestDueJobsAreOrderedByPriorityThenByDueTime(t *testing.T) {
	now := time.Date(2026, 12, 20, 10, 30, 0, 0, time.UTC)
	jobs := []*job.Job{
		{ID: "low", Priority: 1, DueAt: now.Add(-time.Hour)},
		{ID: "due now", Priority: 5, DueAt: now},
		{ID: "due longest", Priority: 5, DueAt: now.Add(-2 * time.Second), CreatedAt: now.Add(-2 * time.Second)},
		// Created first, but due later than the one above because it failed.
		{ID: "retry", Priority: 5, DueAt: now.Add(-time.Second), CreatedAt: now.Add(-time.Minute)},
		{ID: "high", Priority: 10, DueAt: now},
		{ID: "not due", Priority: 20, DueAt: now.Add(time.Nanosecond)},
		{ID: "assigned", Priority: 20, DueAt: now, Status: job.StatusAssigned},
	}

	var ids []string
	for _, j := range dueJobs(jobs, now) {
		ids = append(ids, j.ID)
	}

	assert.Equal(t, []string{"high", "due longest", "retry", "due now", "low"}, ids)
}

func TestWaitsDoubleUpToTheLongest(t *testing.T) {
	for failures, want := range map[int]time.Duration{
		1:   5 * time.Second,
		2:   10 * time.Second,
		10:  2560 * time.Second,
		11:  time.Hour, // 5120s without the limit
		100: time.Hour,
	} {
		assert.Equal(t, want, retryWait(failures, 5*time.Second, time.Hour), "%d failures", failures)
	}
}

func TestJobWaitsLongerAfterEachFailedAttempt(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	j := job.New("https://receiver.test/hook", []byte("{}"), 0, 8)
	require.NoError(t, s.applier.SubmitJob(j))
	fail := func() *job.Job {
		assigned, err := s.applier.AssignJob(j.ID, "worker-1")
		require.NoError(t, err)
		require.NoError(t, s.RecordResult(assigned.AttemptID(), "worker-1", &job.Result{Error: "status 503"}))
		failed, err := fsm.Job(j.ID)
		require.NoError(t, err)
		return failed
	}

	// Each wait is up to a fifth longer, chosen at random.
	inRange := func(failed *job.Job, shortest time.Duration) {
		wait := failed.DueAt.Sub(failed.CompletedAt)
		assert.True(t, wait >= shortest && wait <= shortest*6/5, "waits %v, want %v to %v", wait, shortest, shortest*6/5)
	}

	for _, seconds := range []int{5, 10, 20, 40, 80, 160, 320} {
		failed := fail()
		assert.Equal(t, job.StatusPending, failed.Status)
		inRange(failed, time.Duration(seconds)*time.Second)
	}
	assert.Equal(t, job.StatusFailed, fail().Status)

	require.NoError(t, s.applier.RetryFromDLQ(j.ID))
	inRange(fail(), 5*time.Second) // the waits start over
}

func TestJobsThatFailTogetherAreDueApart(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	waits := map[time.Duration]bool{}
	for range 5 {
		j := newJob(5)
		require.NoError(t, s.applier.SubmitJob(j))
		assigned, err := s.applier.AssignJob(j.ID, "worker-1")
		require.NoError(t, err)
		require.NoError(t, s.RecordResult(assigned.AttemptID(), "worker-1", &job.Result{Error: "status 503"}))
		failed, err := fsm.Job(j.ID)
		require.NoError(t, err)
		waits[failed.DueAt.Sub(failed.CompletedAt)] = true
	}

	assert.Len(t, waits, 5)
}

// The loop runs without a ticker, so only a wake-up can start a pass.
func TestWakeAndFreedSlotAssignJobsWithoutATick(t *testing.T) {
	s, _, _ := newLeaderScheduler(t)
	core, logs := observer.New(zap.DebugLevel)
	s.logger = zap.New(core)
	w := &fakeWorker{jobs: make(chan *proto.Job, 2)}
	require.NoError(t, s.RegisterWorker("worker-2", serveWorker(t, w), 1))
	s.loads["worker-1"] = workerLoad{activeJobs: 10}
	go s.run(t.Context(), nil)
	pushed := func() string {
		select {
		case j := <-w.jobs:
			return j.Id
		case <-time.After(5 * time.Second):
			t.Fatal("no job was pushed")
			return ""
		}
	}

	first, second := newJob(5), newJob(5)
	require.NoError(t, s.applier.SubmitJob(first))
	s.Wake()
	require.Equal(t, first.ID, pushed())

	require.NoError(t, s.applier.SubmitJob(second))
	s.Wake()
	require.Eventually(t, func() bool { return logs.FilterMessage("No available workers").Len() > 0 }, 5*time.Second, time.Millisecond)

	require.NoError(t, s.RecordResult(job.AttemptID{JobID: first.ID, Attempt: 1}, "worker-2", &job.Result{Success: true}))
	assert.Equal(t, second.ID, pushed())
}

// The loop runs without a ticker, so the job must not wait for one either.
func TestJobMovesOnFromAWorkerThatFailedItsPush(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	require.NoError(t, s.RegisterWorker("worker-2", serveWorker(t, proto.UnimplementedWorkerServiceServer{}), 10))
	w := &fakeWorker{jobs: make(chan *proto.Job, 1)}
	require.NoError(t, s.RegisterWorker("worker-3", serveWorker(t, w), 10))
	s.loads["worker-1"] = workerLoad{activeJobs: 10}
	s.loads["worker-3"] = workerLoad{activeJobs: 5} // so worker-2 is tried first
	j := newJob(5)
	require.NoError(t, s.applier.SubmitJob(j))
	go s.run(t.Context(), nil)

	s.Wake()

	select {
	case pushed := <-w.jobs:
		assert.Equal(t, int64(2), pushed.Attempt, "worker-2 was tried once")
	case <-time.After(5 * time.Second):
		t.Fatal("the job was not pushed to worker-3")
	}
	got, err := fsm.Job(j.ID)
	require.NoError(t, err)
	assert.Equal(t, 0, got.FailedAttempts)
}

func TestHeartbeatMakesAWorkerThatFailedAPushAvailableAgain(t *testing.T) {
	s, _, _ := newLeaderScheduler(t)
	s.loads["worker-1"] = workerLoad{activeJobs: 10}

	s.markPushFailed("worker-2")
	assert.Nil(t, s.leastLoadedWorker())

	s.RecordWorkerHeartbeat("worker-2", 0, nil)
	assert.Equal(t, "worker-2", s.leastLoadedWorker().ID)
}

func TestFailingWorkerGetsOnePushPerPass(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	require.NoError(t, s.RegisterWorker("worker-2", serveWorker(t, proto.UnimplementedWorkerServiceServer{}), 10))
	require.NoError(t, s.RegisterWorker("worker-3", serveWorker(t, &fakeWorker{jobs: make(chan *proto.Job, 1)}), 10))
	s.loads["worker-1"] = workerLoad{activeJobs: 10}
	s.loads["worker-3"] = workerLoad{activeJobs: 5} // so worker-2 is tried first
	first, second := newJob(9), newJob(1)
	require.NoError(t, s.applier.SubmitJob(first))
	require.NoError(t, s.applier.SubmitJob(second))

	s.schedulePendingJobs(t.Context())

	st, _ := status(t, fsm, first.ID)
	assert.Equal(t, job.StatusPending, st)
	st, worker := status(t, fsm, second.ID)
	assert.Equal(t, job.StatusAssigned, st)
	assert.Equal(t, "worker-3", worker)
}
