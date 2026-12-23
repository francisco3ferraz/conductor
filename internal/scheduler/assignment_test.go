package scheduler

import (
	"context"
	"net"
	"testing"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

func serveWorker(t *testing.T, w *fakeWorker) string {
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
