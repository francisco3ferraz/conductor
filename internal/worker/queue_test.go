package worker

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// succeededReporter records the IDs of the jobs that succeed, in order.
type succeededReporter struct{ ids chan string }

func (r *succeededReporter) ReportResult(_ context.Context, id job.AttemptID, result *job.Result) error {
	if result.Success {
		r.ids <- id.JobID
	}
	return nil
}

// received empties ids without waiting for more.
func received(ids chan string) []string {
	var list []string
	for len(ids) > 0 {
		list = append(list, <-ids)
	}
	return list
}

// pushedJob is a 1-3s job as the leader pushes it: already assigned.
func pushedJob(t *testing.T, priority int) *job.Job {
	t.Helper()
	j := job.New(job.TypeImageProcessing, []byte("x"), priority, 3, 0, "test")
	require.NoError(t, j.Assign("test-worker"))
	return j
}

func TestJobQueue_RunsHighestPriorityFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reporter := &succeededReporter{ids: make(chan string, 10)}
		queue := NewJobQueue(NewExecutor("test-worker", zap.NewNop()), reporter, 1, zap.NewNop())
		low, high, med := pushedJob(t, 1), pushedJob(t, 10), pushedJob(t, 5)
		for _, j := range []*job.Job{low, high, med} {
			require.NoError(t, queue.Enqueue(t.Context(), j))
		}

		queue.Start()
		defer queue.Stop()
		time.Sleep(9 * time.Second)

		assert.Equal(t, []string{high.ID, med.ID, low.ID}, received(reporter.ids))
	})
}

func TestJobQueue_RunsOldestFirstAmongEqualPriorities(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reporter := &succeededReporter{ids: make(chan string, 10)}
		queue := NewJobQueue(NewExecutor("test-worker", zap.NewNop()), reporter, 1, zap.NewNop())
		var jobs []*job.Job
		for range 3 {
			jobs = append(jobs, pushedJob(t, 5))
			time.Sleep(time.Millisecond)
		}
		for _, i := range []int{2, 0, 1} {
			require.NoError(t, queue.Enqueue(t.Context(), jobs[i]))
		}

		queue.Start()
		defer queue.Stop()
		time.Sleep(9 * time.Second)

		assert.Equal(t, []string{jobs[0].ID, jobs[1].ID, jobs[2].ID}, received(reporter.ids))
	})
}

func TestJobQueue_RunsAsManyJobsAtOnceAsItHasSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reporter := &succeededReporter{ids: make(chan string, 20)}
		queue := NewJobQueue(NewExecutor("test-worker", zap.NewNop()), reporter, 3, zap.NewNop())
		queue.Start()
		defer queue.Stop()
		var ids []string
		for range 10 {
			j := pushedJob(t, 5)
			ids = append(ids, j.ID)
			require.NoError(t, queue.Enqueue(t.Context(), j))
		}

		synctest.Wait()
		assert.Len(t, queue.Running(), 3)
		assert.Len(t, queue.Held(), 10)

		time.Sleep(30 * time.Second)
		assert.ElementsMatch(t, ids, received(reporter.ids))
		assert.Empty(t, queue.Held())
	})
}

// blockingReporter holds every report until release is closed.
type blockingReporter struct {
	reporting chan string
	release   chan struct{}
}

func (b *blockingReporter) ReportResult(_ context.Context, id job.AttemptID, _ *job.Result) error {
	b.reporting <- id.JobID
	<-b.release
	return nil
}

func TestJobQueue_ListsOnlyStartedJobsAsRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reporter := &blockingReporter{reporting: make(chan string, 2), release: make(chan struct{})}
		queue := NewJobQueue(NewExecutor("test-worker", zap.NewNop()), reporter, 1, zap.NewNop())
		queue.Start()
		defer queue.Stop()

		first, second := pushedJob(t, 5), pushedJob(t, 5)
		require.NoError(t, queue.Enqueue(t.Context(), first))
		require.Equal(t, first.ID, <-reporter.reporting)

		// first is stuck delivering its result, so second waits in the queue.
		require.NoError(t, queue.Enqueue(t.Context(), second))
		synctest.Wait()
		assert.ElementsMatch(t, []*proto.JobAttempt{{JobId: first.ID, Attempt: 1}, {JobId: second.ID, Attempt: 1}}, queue.Held())
		assert.Equal(t, []*proto.JobAttempt{{JobId: first.ID, Attempt: 1}}, queue.Running())

		close(reporter.release)
		require.Equal(t, second.ID, <-reporter.reporting)
		synctest.Wait()
		assert.Empty(t, queue.Held())
		assert.Empty(t, queue.Running())
	})
}

func TestJobQueue_HoldsJobUntilResultDelivered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reporter := &blockingReporter{reporting: make(chan string, 1), release: make(chan struct{})}
		queue := NewJobQueue(NewExecutor("test-worker", zap.NewNop()), reporter, 1, zap.NewNop())
		queue.Start()
		defer queue.Stop()

		j := pushedJob(t, 5)
		require.NoError(t, queue.Enqueue(t.Context(), j))
		assert.Equal(t, []*proto.JobAttempt{{JobId: j.ID, Attempt: 1}}, queue.Held(), "held from the moment it is queued")

		require.Equal(t, j.ID, <-reporter.reporting)
		assert.Equal(t, []*proto.JobAttempt{{JobId: j.ID, Attempt: 1}}, queue.Held(), "still held while its result is being delivered")

		close(reporter.release)
		synctest.Wait()
		assert.Empty(t, queue.Held())
	})
}

// refusingReporter answers every report as the leader does for an attempt that
// is no longer current.
type refusingReporter struct{ reports chan job.AttemptID }

func (r *refusingReporter) ReportResult(_ context.Context, id job.AttemptID, _ *job.Result) error {
	r.reports <- id
	return status.Error(codes.FailedPrecondition, "job is on attempt 2, not 1")
}

func TestJobQueue_DropsRefusedResult(t *testing.T) {
	reporter := &refusingReporter{reports: make(chan job.AttemptID, 10)}
	queue := NewJobQueue(NewExecutor("test-worker", zap.NewNop()), reporter, 1, zap.NewNop())
	queue.Start()

	j := job.New(job.TypeTestSleep, nil, 5, 3, 0, "test")
	require.NoError(t, j.Assign("test-worker"))
	queue.Enqueue(context.Background(), j)
	require.Eventually(t, func() bool { return len(queue.Running()) == 1 }, 5*time.Second, time.Millisecond)
	require.True(t, queue.Cancel(j.AttemptID()))

	require.Eventually(t, func() bool { return len(queue.Held()) == 0 }, 5*time.Second, time.Millisecond)
	queue.Stop()
	assert.Len(t, reporter.reports, 1)
}

// sleepAttempt is one attempt of job "j", which runs 30s unless stopped.
func sleepAttempt(attempt int64) *job.Job {
	return &job.Job{ID: "j", Attempt: attempt, Type: job.TypeTestSleep, Status: job.StatusAssigned}
}

func TestJobQueue_NewerAttemptReplacesQueuedOne(t *testing.T) {
	queue := NewJobQueue(NewExecutor("test-worker", zap.NewNop()), nil, 1, zap.NewNop()) // not started: jobs stay queued

	require.NoError(t, queue.Enqueue(context.Background(), sleepAttempt(1)))
	require.NoError(t, queue.Enqueue(context.Background(), sleepAttempt(3)))
	assert.Equal(t, []*proto.JobAttempt{{JobId: "j", Attempt: 3}}, queue.Held())

	assert.EqualError(t, queue.Enqueue(context.Background(), sleepAttempt(2)), "already holds attempt 3 of job j, not taking attempt 2")
	assert.Equal(t, []*proto.JobAttempt{{JobId: "j", Attempt: 3}}, queue.Held())
	assert.Len(t, queue.queue, 1)
}

// delivery is a result that reached the leader.
type delivery struct {
	jobID, errMsg string
	after         time.Duration
}

// leaderReporter delivers results until its caller gives up. While down is set
// it never answers.
type leaderReporter struct {
	start      time.Time
	down       bool
	deliveries chan delivery
}

func (r *leaderReporter) ReportResult(ctx context.Context, id job.AttemptID, result *job.Result) error {
	if r.down {
		<-ctx.Done()
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	r.deliveries <- delivery{id.JobID, result.Error, time.Since(r.start)}
	return nil
}

func TestJobQueue_ShutdownDeliversTheResultsOfHeldJobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reporter := &leaderReporter{start: time.Now(), deliveries: make(chan delivery, 10)}
		queue := NewJobQueue(NewExecutor("test-worker", zap.NewNop()), reporter, 1, zap.NewNop())
		queue.Start()
		running, queued := pushedJob(t, 5), pushedJob(t, 1)
		require.NoError(t, queue.Enqueue(t.Context(), running))
		require.NoError(t, queue.Enqueue(t.Context(), queued))
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()

		queue.Shutdown(ctx)

		require.Len(t, reporter.deliveries, 2)
		for _, want := range []string{running.ID, queued.ID} {
			got := <-reporter.deliveries
			assert.Equal(t, want, got.jobID)
			assert.Empty(t, got.errMsg)
		}
		assert.NoError(t, ctx.Err(), "it returns as soon as the jobs are done")
		assert.EqualError(t, queue.Enqueue(t.Context(), pushedJob(t, 5)), "worker is stopping")
	})
}

func TestJobQueue_ShutdownCancelsAndReportsJobsThatTakeTooLong(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reporter := &leaderReporter{start: time.Now(), deliveries: make(chan delivery, 10)}
		queue := NewJobQueue(NewExecutor("test-worker", zap.NewNop()), reporter, 1, zap.NewNop())
		queue.Start()
		for _, id := range []string{"running", "queued"} {
			require.NoError(t, queue.Enqueue(t.Context(), &job.Job{ID: id, Attempt: 1, Type: job.TypeTestSleep, Status: job.StatusAssigned}))
			synctest.Wait()
		}
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()

		queue.Shutdown(ctx)

		require.Len(t, reporter.deliveries, 2)
		assert.Equal(t, delivery{"running", "context canceled", 20 * time.Second}, <-reporter.deliveries)
		assert.Equal(t, delivery{"queued", "context canceled", 20 * time.Second}, <-reporter.deliveries)
	})
}

func TestJobQueue_ShutdownEndsWithoutALeader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		queue := NewJobQueue(NewExecutor("test-worker", zap.NewNop()), &leaderReporter{down: true}, 1, zap.NewNop())
		queue.Start()
		require.NoError(t, queue.Enqueue(t.Context(), pushedJob(t, 5)))
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()

		queue.Shutdown(ctx)

		assert.Equal(t, 25*time.Second, time.Since(start), "20s for the jobs and 5s for reporting")
	})
}

// Stopping right after starting catches workers about to wait for a job.
func TestJobQueue_StopAlwaysReturns(t *testing.T) {
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		for range 20000 {
			queue := NewJobQueue(NewExecutor("test-worker", zap.NewNop()), nil, 4, zap.NewNop())
			queue.Start()
			queue.Stop()
		}
	}()
	select {
	case <-stopped:
	case <-time.After(20 * time.Second):
		t.Fatal("Stop is stuck")
	}
}

// Each attempt replaces the one before it at some stage of being queued,
// started or stopped. Free slots let a new attempt start at once, but it must
// wait until the old one has stopped.
func TestJobQueue_NeverRunsTwoAttemptsOfAJobAtOnce(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	queue := NewJobQueue(NewExecutor("test-worker", zap.New(core)), nil, 4, zap.NewNop())
	queue.Start()
	defer queue.Stop()

	const last = 300
	for attempt := int64(1); attempt <= last; attempt++ {
		require.NoError(t, queue.Enqueue(context.Background(), sleepAttempt(attempt)))
		time.Sleep(time.Duration(attempt%4) * 50 * time.Microsecond)
	}
	require.Eventually(t, func() bool {
		held := queue.Held()
		return len(held) == 1 && held[0].Attempt == last && len(queue.Running()) == 1
	}, 5*time.Second, time.Millisecond)
	require.True(t, queue.Cancel(job.AttemptID{JobID: "j", Attempt: last}))
	require.Eventually(t, func() bool { return len(queue.Held()) == 0 }, 5*time.Second, time.Millisecond)

	entries := logs.All()
	require.NotEmpty(t, entries)
	require.Zero(t, len(entries)%2)
	for i := 0; i < len(entries); i += 2 {
		require.Equal(t, "Executing job", entries[i].Message, "entry %d", i)
		require.Equal(t, "Job execution complete", entries[i+1].Message, "entry %d", i+1)
		require.Equal(t, entries[i].ContextMap()["attempt"], entries[i+1].ContextMap()["attempt"])
	}
	assert.Equal(t, int64(last), entries[len(entries)-1].ContextMap()["attempt"])
}
