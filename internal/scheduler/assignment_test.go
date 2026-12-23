package scheduler

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/rpc"
	"github.com/francisco3ferraz/conductor/internal/worker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

// fakeWorker accepts every job and records it, and passes each cancel to onCancel.
type fakeWorker struct {
	proto.UnimplementedWorkerServiceServer
	jobs     chan *proto.Job
	onCancel func(*proto.WorkerCancelJobRequest)
}

func (w *fakeWorker) AssignJob(_ context.Context, req *proto.AssignJobRequest) (*proto.AssignJobResponse, error) {
	w.jobs <- req.Job
	return &proto.AssignJobResponse{Accepted: true}, nil
}

func (w *fakeWorker) CancelJob(_ context.Context, req *proto.WorkerCancelJobRequest) (*proto.WorkerCancelJobResponse, error) {
	w.onCancel(req)
	return &proto.WorkerCancelJobResponse{Cancelled: true}, nil
}

// slowNetwork is a real worker whose pushes run beforePush on their way to it.
type slowNetwork struct {
	*rpc.WorkerServer
	beforePush func()
}

func (n *slowNetwork) AssignJob(ctx context.Context, req *proto.AssignJobRequest) (*proto.AssignJobResponse, error) {
	n.beforePush()
	return n.WorkerServer.AssignJob(ctx, req)
}

func TestJobCancelledBeforeItsPushArrivesIsStopped(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	j := job.New(job.TypeTestSleep, nil, 5, 3, 0, "node-1") // runs 30s unless stopped
	queue := worker.NewJobQueue(worker.NewExecutor("worker-2", zap.NewNop()), nil, 1, zap.NewNop())
	queue.Start()
	t.Cleanup(queue.Stop)
	addr := serveWorker(t, &slowNetwork{rpc.NewWorkerServer(queue, zap.NewNop()), func() {
		require.NoError(t, s.applier.CancelJob(j.ID))
		require.Error(t, s.CancelJobOnWorker(context.Background(), job.AttemptID{JobID: j.ID, Attempt: 1}, "worker-2", "user_cancelled"), "the worker does not hold the job yet")
	}})
	require.NoError(t, s.RegisterWorker("worker-2", addr, 1))
	s.loads["worker-1"] = workerLoad{activeJobs: 10} // full, so the job goes to worker-2
	require.NoError(t, s.applier.SubmitJob(j))

	s.schedulePendingJobs(context.Background())

	require.Eventually(t, func() bool { return len(queue.Held()) == 0 }, 5*time.Second, time.Millisecond)
	st, _ := status(t, fsm, j.ID)
	assert.Equal(t, job.StatusCancelled, st)
}

func serveWorker(t *testing.T, w proto.WorkerServiceServer) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	proto.RegisterWorkerServiceServer(srv, w)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)
	return l.Addr().String()
}

// A worker only starts a job that arrives as assigned.
func TestPushedJobIsAssignedToTheWorker(t *testing.T) {
	s, _, _ := newLeaderScheduler(t)
	w := &fakeWorker{jobs: make(chan *proto.Job, 1)}

	require.NoError(t, s.RegisterWorker("worker-2", serveWorker(t, w), 1))
	s.loads["worker-1"] = workerLoad{activeJobs: 10} // full, so the job goes to worker-2
	j := job.New(job.TypeImageProcessing, []byte("x"), 5, 3, 0, "node-1")
	require.NoError(t, s.applier.SubmitJob(j))
	s.schedulePendingJobs(context.Background())

	pushed := <-w.jobs
	assert.Equal(t, j.ID, pushed.Id)
	assert.Equal(t, int64(1), pushed.Attempt)
	assert.Equal(t, "assigned", pushed.Status)
	assert.Equal(t, "worker-2", pushed.AssignedTo)
}
