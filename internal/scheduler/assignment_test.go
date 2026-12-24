package scheduler

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/worker"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"
)

// fakeWorker accepts every job and records it.
type fakeWorker struct {
	proto.UnimplementedWorkerServiceServer
	jobs chan *proto.Job
}

func (w *fakeWorker) AssignJob(_ context.Context, req *proto.AssignJobRequest) (*proto.AssignJobResponse, error) {
	w.jobs <- req.Job
	return &proto.AssignJobResponse{Accepted: true}, nil
}

// slowNetwork is a real worker behind a network that decides when a push is
// delivered and answered.
type slowNetwork struct {
	*worker.Server
	carry func(ctx context.Context, deliver func() (*proto.AssignJobResponse, error)) (*proto.AssignJobResponse, error)
}

func (n *slowNetwork) AssignJob(ctx context.Context, req *proto.AssignJobRequest) (*proto.AssignJobResponse, error) {
	return n.carry(ctx, func() (*proto.AssignJobResponse, error) { return n.Server.AssignJob(ctx, req) })
}

// silentReceiver returns the URL of a receiver that never answers, an executor
// that may send to it, and a channel that gets the job ID of each request.
func silentReceiver(t *testing.T) (string, *worker.Executor, <-chan string) {
	t.Helper()
	requests := make(chan string, 10)
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body) // or the server does not notice the worker hanging up
		requests <- r.Header.Get("webhook-id")
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	return srv.URL, worker.NewExecutor(map[string][]byte{srv.Listener.Addr().String(): []byte("key")}, zap.NewNop()), requests
}

// submitToRealWorker submits a job that runs until its request times out, 10s
// later, unless stopped. The only worker with a free slot is worker-2, whose job
// queue it returns.
func submitToRealWorker(t *testing.T, s *Scheduler, network *slowNetwork) (string, *worker.JobQueue) {
	t.Helper()
	url, executor, _ := silentReceiver(t)
	queue := worker.NewJobQueue(executor, nil, 2, zap.NewNop())
	queue.Start()
	t.Cleanup(queue.Stop)
	network.Server = worker.NewServer(queue, zap.NewNop())
	require.NoError(t, s.RegisterWorker("worker-2", serveWorker(t, network), 2))
	s.loads["worker-1"] = workerLoad{activeJobs: 10}
	j := job.New(url, []byte("{}"), 5, 3)
	require.NoError(t, s.applier.SubmitJob(j))
	return j.ID, queue
}

func TestJobCancelledBeforeItsPushArrivesIsStopped(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	var id string
	id, queue := submitToRealWorker(t, s, &slowNetwork{carry: func(_ context.Context, deliver func() (*proto.AssignJobResponse, error)) (*proto.AssignJobResponse, error) {
		assert.NoError(t, s.applier.CancelJob(id))
		assert.Error(t, s.CancelJobOnWorker(context.Background(), job.AttemptID{JobID: id, Attempt: 1}, "worker-2", "user_cancelled"), "the worker does not hold the job yet")
		return deliver()
	}})

	s.schedulePendingJobs(context.Background())

	require.Eventually(t, func() bool { return len(queue.Held()) == 0 }, 5*time.Second, time.Millisecond)
	st, _ := status(t, fsm, id)
	assert.Equal(t, job.StatusCancelled, st)
}

// The master gives up on the first push, so it assigns the job again, but the
// worker did receive that push and is running it.
func TestPushThatTimedOutButArrivedIsReplacedByTheNextAttempt(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	s.cfg.Scheduler.AssignmentTimeout = 200 * time.Millisecond
	pushes := 0
	id, queue := submitToRealWorker(t, s, &slowNetwork{carry: func(ctx context.Context, deliver func() (*proto.AssignJobResponse, error)) (*proto.AssignJobResponse, error) {
		resp, err := deliver()
		if pushes++; pushes == 1 {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return resp, err
	}})

	s.schedulePendingJobs(context.Background())
	st, _ := status(t, fsm, id)
	require.Equal(t, job.StatusPending, st)
	require.Equal(t, attempts(id, 1), queue.Held())

	s.RecordWorkerHeartbeat("worker-2", 1, queue.Held())
	s.schedulePendingJobs(context.Background())

	require.Eventually(t, func() bool { return len(queue.Held()) == 1 }, 5*time.Second, time.Millisecond)
	assert.Equal(t, attempts(id, 2), queue.Held())
	st, _ = status(t, fsm, id)
	assert.Equal(t, job.StatusAssigned, st)
	assert.True(t, queue.Cancel(job.AttemptID{JobID: id, Attempt: 2}))
}

// The push reaches the worker, but its answer does not reach the leader in time.
// The worker reports the result before the leader gives up on the push.
func TestPushThatTimedOutButCompletedIsNotRolledBack(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	s.cfg.Scheduler.AssignmentTimeout = 200 * time.Millisecond
	core, logs := observer.New(zap.InfoLevel)
	s.logger = zap.New(core)
	var id string
	id, _ = submitToRealWorker(t, s, &slowNetwork{carry: func(ctx context.Context, _ func() (*proto.AssignJobResponse, error)) (*proto.AssignJobResponse, error) {
		assert.NoError(t, s.applier.CompleteJob(job.AttemptID{JobID: id, Attempt: 1}, "worker-2", &job.Result{Success: true}))
		<-ctx.Done()
		return nil, ctx.Err()
	}})

	s.schedulePendingJobs(context.Background())

	st, _ := status(t, fsm, id)
	assert.Equal(t, job.StatusCompleted, st)
	assert.Equal(t, 1, logs.FilterMessage("Job moved on, assignment not rolled back").Len())
	assert.Zero(t, logs.FilterMessage("Rolled back job assignment").Len())
}

func TestSchedulingLatencyLastsUntilTheWorkerAccepts(t *testing.T) {
	s, _, _ := newLeaderScheduler(t)
	pushes := 0
	submitToRealWorker(t, s, &slowNetwork{carry: func(context.Context, func() (*proto.AssignJobResponse, error)) (*proto.AssignJobResponse, error) {
		if pushes++; pushes == 1 {
			return &proto.AssignJobResponse{Accepted: false}, nil
		}
		time.Sleep(100 * time.Millisecond)
		return &proto.AssignJobResponse{Accepted: true}, nil
	}})
	reg := prometheus.NewRegistry()
	reg.MustRegister(s.metrics.SchedulingLatency)
	latency := func() (count uint64, seconds float64) {
		families, err := reg.Gather()
		require.NoError(t, err)
		h := families[0].GetMetric()[0].GetHistogram()
		return h.GetSampleCount(), h.GetSampleSum()
	}

	s.schedulePendingJobs(context.Background())
	count, _ := latency()
	assert.Zero(t, count, "the worker refused the job")

	s.RecordWorkerHeartbeat("worker-2", 0, nil)
	s.schedulePendingJobs(context.Background())
	count, seconds := latency()
	assert.Equal(t, uint64(1), count)
	assert.GreaterOrEqual(t, seconds, 0.1)
}

func serveWorker(t *testing.T, w proto.WorkerServiceServer) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer(grpc.UnaryInterceptor(testAuth.AuthInterceptor()))
	proto.RegisterWorkerServiceServer(srv, w)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)
	return l.Addr().String()
}

func TestJobsAreAssignedInGroupsOfSixteen(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t) // with one job assigned already
	s.loads["worker-1"] = workerLoad{activeJobs: 10}
	var assignedAtPush []int
	w := &slowNetwork{Server: &worker.Server{}, carry: func(context.Context, func() (*proto.AssignJobResponse, error)) (*proto.AssignJobResponse, error) {
		_, assigned, _ := fsm.JobCounts()
		assignedAtPush = append(assignedAtPush, assigned-1)
		return &proto.AssignJobResponse{Accepted: true}, nil
	}}
	require.NoError(t, s.RegisterWorker("worker-2", serveWorker(t, w), 20))
	for range 17 {
		require.NoError(t, s.applier.SubmitJob(newJob(5)))
	}

	s.schedulePendingJobs(t.Context())

	assert.Equal(t, append(slices.Repeat([]int{16}, 16), 17), assignedAtPush)
}

func TestPushCarriesWhatTheWorkerNeeds(t *testing.T) {
	s, _, _ := newLeaderScheduler(t)
	w := &fakeWorker{jobs: make(chan *proto.Job, 1)}

	require.NoError(t, s.RegisterWorker("worker-2", serveWorker(t, w), 1))
	s.loads["worker-1"] = workerLoad{activeJobs: 10} // full, so the job goes to worker-2
	j := newJob(5)
	require.NoError(t, s.applier.SubmitJob(j))
	s.schedulePendingJobs(context.Background())

	pushed := <-w.jobs
	assert.Equal(t, j.ID, pushed.Id)
	assert.Equal(t, "https://receiver.test/hook", pushed.Url)
	assert.Equal(t, "{}", string(pushed.Body))
	assert.Equal(t, int64(1), pushed.Attempt)
}
