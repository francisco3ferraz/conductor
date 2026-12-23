package rpc

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	proto "github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/worker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// reportedJobs records which jobs delivered a result, meaning they executed.
type reportedJobs struct {
	mu  sync.Mutex
	ids []string
}

func (r *reportedJobs) ReportResult(_ context.Context, jobID string, _ *job.Result) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ids = append(r.ids, jobID)
	return nil
}

// startWorkerServer returns a worker that runs one job at a time.
func startWorkerServer(t *testing.T) (*WorkerServer, *worker.JobQueue, *reportedJobs) {
	t.Helper()
	reported := &reportedJobs{}
	exec := worker.NewExecutor("worker-1", zap.NewNop())
	queue := worker.NewJobQueue(exec, reported, 1, zap.NewNop())
	queue.Start()
	t.Cleanup(queue.Stop)
	return NewWorkerServer(queue, zap.NewNop()), queue, reported
}

// assignSleep pushes a job that runs for 30s unless it is cancelled.
func assignSleep(t *testing.T, s *WorkerServer, id string) {
	t.Helper()
	_, err := s.AssignJob(context.Background(), &proto.AssignJobRequest{Job: &proto.Job{Id: id, Type: "test_sleep", Status: "assigned"}})
	require.NoError(t, err)
}

func cancelOn(t *testing.T, s *WorkerServer, id string) bool {
	t.Helper()
	resp, err := s.CancelJob(context.Background(), &proto.WorkerCancelJobRequest{JobId: id})
	require.NoError(t, err)
	return resp.Cancelled
}

func TestCancelledQueuedJobNeverRuns(t *testing.T) {
	s, queue, reported := startWorkerServer(t)
	assignSleep(t, s, "running")
	require.Eventually(t, func() bool { return slices.Equal(queue.RunningJobIDs(), []string{"running"}) }, 5*time.Second, time.Millisecond)
	assignSleep(t, s, "queued")

	assert.True(t, cancelOn(t, s, "queued"))
	assert.Equal(t, []string{"running"}, queue.HeldJobIDs())

	assert.True(t, cancelOn(t, s, "running"))
	require.Eventually(t, func() bool { return len(queue.HeldJobIDs()) == 0 }, 5*time.Second, time.Millisecond)
	reported.mu.Lock()
	defer reported.mu.Unlock()
	assert.Equal(t, []string{"running"}, reported.ids)

	assert.False(t, cancelOn(t, s, "never-assigned"))
}

// Cancelling right after the push hits the job at every stage of being taken
// off the queue and started. A lost cancel would leave it sleeping for 30s.
func TestCancelIsNotLostWhileJobStarts(t *testing.T) {
	s, queue, _ := startWorkerServer(t)
	for i := range 500 {
		id := fmt.Sprintf("job-%d", i)
		assignSleep(t, s, id)
		require.True(t, cancelOn(t, s, id), id)
	}
	require.Eventually(t, func() bool { return len(queue.HeldJobIDs()) == 0 }, 5*time.Second, time.Millisecond)
}

func TestAssignJobRefusesWhatItCannotParse(t *testing.T) {
	exec := worker.NewExecutor("worker-1", zap.NewNop())
	queue := worker.NewJobQueue(exec, nil, 1, zap.NewNop()) // not started: jobs stay queued
	s := NewWorkerServer(queue, zap.NewNop())

	for _, bad := range []*proto.Job{
		{Id: "bad-type", Type: "mine_bitcoin", Status: "assigned"},
		{Id: "bad-status", Type: "test_sleep", Status: "paused"},
	} {
		_, err := s.AssignJob(context.Background(), &proto.AssignJobRequest{Job: bad})
		assert.Equal(t, codes.InvalidArgument, status.Code(err), bad.Id)
	}
	assert.Empty(t, queue.HeldJobIDs())

	resp, err := s.AssignJob(context.Background(), &proto.AssignJobRequest{Job: &proto.Job{Id: "good", Type: "test_sleep", Status: "assigned"}})
	require.NoError(t, err)
	assert.True(t, resp.Accepted)
	assert.Equal(t, []string{"good"}, queue.HeldJobIDs())
}
