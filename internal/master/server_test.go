package master

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/config"
	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/metrics"
	"github.com/francisco3ferraz/conductor/internal/worker"
	"github.com/hashicorp/raft"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	protobuf "google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// newLeaderMaster returns a master on a single-node Raft cluster it leads,
// configured to give jobs 4 attempts by default.
func newLeaderMaster(t *testing.T) (*Server, *consensus.FSM) {
	t.Helper()
	s := newMaster(t, "node-1", deadAddr(t), true)
	require.NoError(t, s.raftNode.WaitForLeader(5*time.Second))
	return s, s.fsm
}

// newMaster returns a master that bootstraps a cluster of its own, or else
// waits to be added to one.
func newMaster(t *testing.T, nodeID, raftAddr string, bootstrap bool) *Server {
	t.Helper()
	fsm := consensus.NewFSM(metrics.New(prometheus.NewRegistry(), "test"), zap.NewNop())
	node, err := consensus.NewRaftNode(&consensus.Config{
		NodeID:            nodeID,
		BindAddr:          raftAddr,
		AdvertiseAddr:     raftAddr,
		DataDir:           t.TempDir(),
		Bootstrap:         bootstrap,
		WillJoin:          !bootstrap,
		HeartbeatTimeout:  500 * time.Millisecond,
		ElectionTimeout:   time.Second,
		SnapshotInterval:  time.Hour,
		SnapshotThreshold: 1000,
	}, fsm, zap.NewNop())
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Shutdown() })

	cfg := &config.Config{
		Raft:      config.RaftConfig{ApplyTimeout: time.Second, BarrierTimeout: time.Second},
		Scheduler: config.SchedulerConfig{MaxAttempts: 4},
		Webhook:   config.WebhookConfig{Receivers: []config.Receiver{{Host: "receiver.test"}, {Host: "receiver.test:8443"}}},
	}
	s := NewServer(node, fsm, nil, cfg, insecure.NewCredentials(), zap.NewNop())
	s.scheduler = &fakeScheduler{applier: s.applier, workers: 1}
	return s
}

func serve(t *testing.T, m proto.MasterServiceServer) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := grpc.NewServer()
	proto.RegisterMasterServiceServer(s, m)
	go func() { _ = s.Serve(l) }()
	t.Cleanup(s.Stop)
	return l.Addr().String()
}

func deadAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	return addr
}

func newWorkerClient(t *testing.T, masters ...string) *worker.Client {
	t.Helper()
	c, err := worker.NewClient("worker-1", masters, "localhost:9001", 4, zap.NewNop(), nil, func() (string, error) { return "unchecked", nil })
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func testCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// fakeLoads is a scheduler that knows the loads in the map, as the leader's
// does, or none, as a follower's.
type fakeLoads struct {
	Scheduler
	activeJobs map[string]int
	heartbeat  time.Time
}

func (f fakeLoads) WorkerLoad(id string) (int, time.Time, bool) {
	active, ok := f.activeJobs[id]
	return active, f.heartbeat, ok
}

func TestListWorkersReportsLoadOnlyWhenKnown(t *testing.T) {
	s, _ := newLeaderMaster(t)
	require.NoError(t, s.applier.RegisterWorker(&consensus.WorkerInfo{ID: "worker-1", Address: "10.0.0.5:9001", MaxConcurrentJobs: 4}))
	at := time.Date(2026, 12, 20, 10, 30, 0, 0, time.UTC)

	for _, tc := range []struct {
		name      string
		scheduler fakeLoads
		want      *proto.WorkerInfo
	}{
		{"leader", fakeLoads{activeJobs: map[string]int{"worker-1": 3}, heartbeat: at},
			&proto.WorkerInfo{Id: "worker-1", Address: "10.0.0.5:9001", MaxConcurrentJobs: 4, ActiveJobs: 3, LastHeartbeat: timestamppb.New(at)}},
		{"follower", fakeLoads{},
			&proto.WorkerInfo{Id: "worker-1", Address: "10.0.0.5:9001", MaxConcurrentJobs: 4}},
	} {
		s.scheduler = tc.scheduler
		resp, err := s.ListWorkers(context.Background(), &proto.ListWorkersRequest{})
		require.NoError(t, err)
		require.Len(t, resp.Workers, 1, tc.name)
		assert.True(t, protobuf.Equal(tc.want, resp.Workers[0]), "%s: got %v, want %v", tc.name, resp.Workers[0], tc.want)
	}
}

func TestClusterHealthCountsRegisteredWorkers(t *testing.T) {
	s, _ := newLeaderMaster(t)
	for _, id := range []string{"worker-1", "worker-2", "worker-3"} {
		require.NoError(t, s.applier.RegisterWorker(&consensus.WorkerInfo{ID: id, MaxConcurrentJobs: 4}))
	}
	require.NoError(t, s.applier.RemoveWorker("worker-3"))

	resp, err := s.GetClusterHealth(context.Background(), &proto.GetClusterHealthRequest{})
	require.NoError(t, err)

	assert.Equal(t, int32(2), resp.WorkerCount)
}

func TestClusterHealthCountsUnfinishedJobs(t *testing.T) {
	s, _ := newLeaderMaster(t)
	assignJob(t, s)
	assignJob(t, s)
	_, err := s.SubmitJob(context.Background(), submission())
	require.NoError(t, err)

	resp, err := s.GetClusterHealth(context.Background(), &proto.GetClusterHealthRequest{})
	require.NoError(t, err)

	assert.Equal(t, int32(1), resp.PendingJobs)
	assert.Equal(t, int32(2), resp.AssignedJobs)
	assert.Equal(t, int32(0), resp.DlqJobs)
}

// The leader's address must be the gRPC one clients can call, not its Raft
// address. That a follower names the leader rather than itself is checked by
// the TLS end-to-end test, which has followers.
func TestClusterHealthNamesTheLeader(t *testing.T) {
	s, _ := newLeaderMaster(t)
	require.NoError(t, s.applier.SetLeader("node-1", "10.0.0.1:9000"))

	resp, err := s.GetClusterHealth(context.Background(), &proto.GetClusterHealthRequest{})
	require.NoError(t, err)

	assert.Equal(t, "node-1", resp.LeaderId)
	assert.Equal(t, "10.0.0.1:9000", resp.LeaderAddress)
	assert.True(t, resp.IsLeader)
}

func TestHeartbeatFromUnregisteredWorkerIsNotFound(t *testing.T) {
	s, _ := newLeaderMaster(t)

	_, err := s.Heartbeat(context.Background(), &proto.HeartbeatRequest{WorkerId: "worker-1", Stats: &proto.WorkerStats{}})

	assert.Equal(t, codes.NotFound, status.Code(err))
}

// fakeScheduler stands in for the workers. It fails attempts without a wait.
type fakeScheduler struct {
	Scheduler
	applier                 *consensus.Applier
	workers, pending, woken int
	pendingTo               map[string]int // by host
	onCancel                func(id job.AttemptID, workerID string) error
}

func (f *fakeScheduler) RecordResult(id job.AttemptID, workerID string, result *job.Result) error {
	if result.Success {
		return f.applier.CompleteJob(id, workerID, result)
	}
	return f.applier.FailJob(id, workerID, result.Error, 0)
}

func (f *fakeScheduler) Wake()                                    { f.woken++ }
func (f *fakeScheduler) RegisterWorker(string, string, int) error { return nil }
func (f *fakeScheduler) WorkerCount() int                         { return f.workers }
func (f *fakeScheduler) PendingJobCount(host string) (int, int)   { return f.pending, f.pendingTo[host] }
func (f *fakeScheduler) CancelJobOnWorker(_ context.Context, id job.AttemptID, workerID, _ string) error {
	return f.onCancel(id, workerID)
}

func submission() *proto.SubmitJobRequest {
	return &proto.SubmitJobRequest{Url: "https://receiver.test/hook", Body: []byte("{}")}
}

// assignJob submits a job allowing 4 failures and assigns attempt 1 to worker-1.
func assignJob(t *testing.T, s *Server) string {
	t.Helper()
	resp, err := s.SubmitJob(context.Background(), submission())
	require.NoError(t, err)
	require.NoError(t, s.applier.RegisterWorker(&consensus.WorkerInfo{ID: "worker-1"}))
	_, err = s.applier.AssignJob(resp.JobId, "worker-1")
	require.NoError(t, err)
	return resp.JobId
}

// worker-1 was given the job, lost it and was given it again. A result it
// delivers late from attempt 1 must not count as attempt 2's.
func TestLateResultFromAnEarlierAttemptIsRefused(t *testing.T) {
	for _, result := range []*job.Result{{Success: true}, {Error: "late"}} {
		s, fsm := newLeaderMaster(t)
		id := assignJob(t, s)
		require.NoError(t, s.applier.UnassignJob(job.AttemptID{JobID: id, Attempt: 1}))
		_, err := s.applier.AssignJob(id, "worker-1")
		require.NoError(t, err)
		before, err := fsm.Job(id)
		require.NoError(t, err)
		c := newWorkerClient(t, serve(t, s))

		err = c.ReportResult(testCtx(t), job.AttemptID{JobID: id, Attempt: 1}, result)

		assert.Equal(t, codes.FailedPrecondition, status.Code(err), "success %t", result.Success)
		after, err := fsm.Job(id)
		require.NoError(t, err)
		assert.Equal(t, before, after, "success %t", result.Success)

		require.NoError(t, c.ReportResult(testCtx(t), job.AttemptID{JobID: id, Attempt: 2}, &job.Result{Success: true}))
		after, err = fsm.Job(id)
		require.NoError(t, err)
		assert.Equal(t, job.StatusCompleted, after.Status)
	}
}

// A cancelled worker reports "context canceled" as a failure, and that report
// can reach the master before the worker has even answered the cancel.
func TestCancelIsRecordedBeforeTheWorkerReportsFailure(t *testing.T) {
	s, fsm := newLeaderMaster(t)
	var reportErr error
	s.scheduler = &fakeScheduler{applier: s.applier, workers: 1, onCancel: func(id job.AttemptID, workerID string) error {
		_, reportErr = s.ReportResult(context.Background(), &proto.ReportResultRequest{
			JobId: id.JobID, Attempt: id.Attempt, WorkerId: workerID, Result: &proto.JobResult{Error: "context canceled"},
		})
		return nil
	}}
	id := assignJob(t, s)

	_, err := s.CancelJob(context.Background(), &proto.CancelJobRequest{JobId: id})

	require.NoError(t, err)
	assert.Error(t, reportErr)
	j, err := fsm.Job(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusCancelled, j.Status)
	assert.Equal(t, 0, j.FailedAttempts)
	assert.Empty(t, j.ErrorMessage)
}

func TestCancelSucceedsWhenTheWorkerCannotBeReached(t *testing.T) {
	s, fsm := newLeaderMaster(t)
	var told []string
	s.scheduler = &fakeScheduler{workers: 1, onCancel: func(id job.AttemptID, workerID string) error {
		assert.Equal(t, int64(1), id.Attempt)
		told = append(told, workerID)
		return errors.New("worker is down")
	}}
	id := assignJob(t, s)

	_, err := s.CancelJob(context.Background(), &proto.CancelJobRequest{JobId: id})

	require.NoError(t, err)
	assert.Equal(t, []string{"worker-1"}, told)
	j, err := fsm.Job(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusCancelled, j.Status)
}

func TestPagesHoldEveryJobOnceOldestFirst(t *testing.T) {
	s, _ := newLeaderMaster(t)
	// job-00 and job-01 are the newest, job-38 and job-39 the oldest; each
	// pair shares a creation time. All 40 exhaust their one attempt.
	base := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	require.NoError(t, s.applier.RegisterWorker(&consensus.WorkerInfo{ID: "worker-1"}))
	for i := range 40 {
		id := fmt.Sprintf("job-%02d", i)
		require.NoError(t, s.applier.SubmitJob(&job.Job{ID: id, MaxAttempts: 1, CreatedAt: base.Add(time.Duration(19-i/2) * time.Minute)}))
		assigned, err := s.applier.AssignJob(id, "worker-1")
		require.NoError(t, err)
		require.NoError(t, s.applier.FailJob(assigned.AttemptID(), "worker-1", "boom", 0))
	}
	var want []string
	for pair := 19; pair >= 0; pair-- {
		want = append(want, fmt.Sprintf("job-%02d", 2*pair), fmt.Sprintf("job-%02d", 2*pair+1))
	}

	lists := map[string]func(limit, offset int32) ([]*proto.Job, int32, error){
		"ListJobs": func(limit, offset int32) ([]*proto.Job, int32, error) {
			resp, err := s.ListJobs(context.Background(), &proto.ListJobsRequest{Limit: limit, Offset: offset})
			return resp.GetJobs(), resp.GetTotal(), err
		},
		"ListDLQ": func(limit, offset int32) ([]*proto.Job, int32, error) {
			resp, err := s.ListDLQ(context.Background(), &proto.ListDLQRequest{Limit: limit, Offset: offset})
			return resp.GetJobs(), resp.GetTotal(), err
		},
	}
	for name, list := range lists {
		t.Run(name, func(t *testing.T) {
			var got []string
			for offset := int32(0); offset < 40; offset += 10 {
				page, total, err := list(10, offset)
				require.NoError(t, err)
				assert.Equal(t, int32(40), total)
				assert.Len(t, page, 10)
				for _, j := range page {
					got = append(got, j.Id)
				}
			}
			assert.Equal(t, want, got)

			page, _, err := list(10, 35)
			require.NoError(t, err)
			assert.Len(t, page, 5, "last, partial page")
			page, _, err = list(10, 41)
			require.NoError(t, err)
			assert.Empty(t, page, "past the end")
			page, _, err = list(0, 0)
			require.NoError(t, err)
			assert.Len(t, page, 40, "no limit given")

			_, _, err = list(-1, 0)
			assert.Equal(t, codes.InvalidArgument, status.Code(err), "negative limit")
			assert.NotPanics(t, func() { _, _, err = list(10, -1) })
			assert.Equal(t, codes.InvalidArgument, status.Code(err), "negative offset")
		})
	}
}

func TestErrorsCarryTheirGRPCCode(t *testing.T) {
	ctx := context.Background()
	s, _ := newLeaderMaster(t)
	s.cfg.Scheduler.MaxPendingJobs = 10
	sched := &fakeScheduler{applier: s.applier, workers: 1}
	s.scheduler = sched
	completed, failed := assignJob(t, s), assignJob(t, s)
	require.NoError(t, s.applier.CompleteJob(job.AttemptID{JobID: completed, Attempt: 1}, "worker-1", &job.Result{Success: true}))
	for attempt := int64(1); attempt <= 4; attempt++ {
		require.NoError(t, s.applier.FailJob(job.AttemptID{JobID: failed, Attempt: attempt}, "worker-1", "boom", 0))
		if attempt < 4 {
			_, err := s.applier.AssignJob(failed, "worker-1")
			require.NoError(t, err)
		}
	}

	code := func(_ any, err error) codes.Code { return status.Code(err) }
	report := func(jobID string, success bool) codes.Code {
		return code(s.ReportResult(ctx, &proto.ReportResultRequest{JobId: jobID, Attempt: 1, WorkerId: "worker-1", Result: &proto.JobResult{Success: success}}))
	}
	assert.Equal(t, codes.NotFound, code(s.GetJobStatus(ctx, &proto.GetJobStatusRequest{JobId: "nope"})))
	assert.Equal(t, codes.NotFound, code(s.CancelJob(ctx, &proto.CancelJobRequest{JobId: "nope"})))
	assert.Equal(t, codes.FailedPrecondition, code(s.CancelJob(ctx, &proto.CancelJobRequest{JobId: completed})))
	assert.Equal(t, codes.FailedPrecondition, code(s.CancelJob(ctx, &proto.CancelJobRequest{JobId: failed})))
	assert.Equal(t, codes.NotFound, code(s.RetryFromDLQ(ctx, &proto.RetryFromDLQRequest{JobId: completed})))
	assert.Equal(t, codes.OK, code(s.RetryFromDLQ(ctx, &proto.RetryFromDLQRequest{JobId: failed})))
	assert.Equal(t, codes.NotFound, report("nope", true))
	assert.Equal(t, codes.NotFound, report("nope", false))
	assert.Equal(t, codes.FailedPrecondition, report(completed, true))
	assert.Equal(t, codes.FailedPrecondition, report(completed, false))

	sched.pending = 10
	assert.Equal(t, codes.ResourceExhausted, code(s.SubmitJob(ctx, submission())))
	sched.pending, sched.workers = 0, 0
	assert.Equal(t, codes.Unavailable, code(s.SubmitJob(ctx, submission())))
}

func TestReceiverWithTooManyPendingJobsDoesNotBlockOthers(t *testing.T) {
	s, _ := newLeaderMaster(t)
	s.cfg.Scheduler.MaxPendingJobs = 10
	s.cfg.Scheduler.MaxPendingPerReceiver = 3
	s.scheduler = &fakeScheduler{workers: 1, pending: 5, pendingTo: map[string]int{"receiver.test": 3, "receiver.test:8443": 2}}
	submit := func(host string) error {
		_, err := s.SubmitJob(context.Background(), &proto.SubmitJobRequest{Url: "https://" + host + "/hook", Body: []byte("{}")})
		return err
	}

	err := submit("receiver.test")
	assert.Equal(t, codes.ResourceExhausted, status.Code(err))
	assert.ErrorContains(t, err, "pending jobs limit for receiver.test reached (3/3)")
	assert.NoError(t, submit("receiver.test:8443"))
}

// Raft failing to commit says nothing about the command, so the caller should
// retry: a worker told anything else would drop its result.
func TestUncommittedCommandsAreUnavailable(t *testing.T) {
	for _, err := range []error{raft.ErrEnqueueTimeout, raft.ErrLeadershipLost, raft.ErrRaftShutdown} {
		assert.Equal(t, codes.Unavailable, status.Code(applyError(fmt.Errorf("failed to apply command: %w", err))), err.Error())
	}
}

// registrationRecorder is a leader that records which workers register.
type registrationRecorder struct {
	proto.UnimplementedMasterServiceServer
	workers chan string
}

func (r *registrationRecorder) RegisterWorker(_ context.Context, req *proto.RegisterWorkerRequest) (*proto.RegisterWorkerResponse, error) {
	r.workers <- req.WorkerId
	return &proto.RegisterWorkerResponse{Success: true}, nil
}

func TestWorkerStopsReportingAResultTheMasterRefuses(t *testing.T) {
	s, _ := newLeaderMaster(t)
	id := assignJob(t, s)
	require.NoError(t, s.applier.CancelJob(id))
	other := &registrationRecorder{workers: make(chan string, 1)}
	c := newWorkerClient(t, serve(t, s), serve(t, other))

	err := c.ReportResult(testCtx(t), job.AttemptID{JobID: id, Attempt: 1}, &job.Result{Error: "context canceled"})

	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.Empty(t, other.workers, "a refused result must not send the worker to another master")
}

// jsonString returns a JSON string of size bytes, quotes included.
func jsonString(size int) []byte {
	return []byte(`"` + strings.Repeat("x", size-2) + `"`)
}

func TestSubmitJobKeepsTheWebhookAsSubmitted(t *testing.T) {
	s, fsm := newLeaderMaster(t)

	for _, tc := range []struct {
		url  string
		body []byte
	}{
		{"https://receiver.test/hook?a=b", []byte("{\"b\": 1,  \"a\": \"é\"}\n")},
		{"http://receiver.test", []byte("[]")},
		{"https://receiver.test:8443/hook", jsonString(256 * 1024)},
	} {
		resp, err := s.SubmitJob(context.Background(), &proto.SubmitJobRequest{Url: tc.url, Body: tc.body})
		require.NoError(t, err, tc.url)
		j, err := fsm.Job(resp.JobId)
		require.NoError(t, err, tc.url)
		assert.Equal(t, tc.url, j.URL)
		assert.True(t, bytes.Equal(tc.body, j.Body), tc.url)
	}
}

func TestSubmitJobRefusesABadWebhook(t *testing.T) {
	s, fsm := newLeaderMaster(t)
	const good = "https://receiver.test/hook"

	for _, tc := range []struct {
		name, url string
		body      []byte
		want      string
	}{
		{"unparsable URL", "https://receiver.test/%zz", []byte("{}"), `parse "https://receiver.test/%zz": invalid URL escape "%zz"`},
		{"no URL", "", []byte("{}"), `URL "" must start with http:// or https://`},
		{"other scheme", "ftp://receiver.test/hook", []byte("{}"), `URL "ftp://receiver.test/hook" must start with http:// or https://`},
		{"unlisted host", "https://other.test/hook", []byte("{}"), `host "other.test" is not in webhook.receivers`},
		{"unlisted port", "https://receiver.test:9000/hook", []byte("{}"), `host "receiver.test:9000" is not in webhook.receivers`},
		{"listed host as the user name", "https://receiver.test@other.test/", []byte("{}"), `host "other.test" is not in webhook.receivers`},
		{"no body", good, nil, "body is not valid JSON"},
		{"body that is not JSON", good, []byte("cat.jpg"), "body is not valid JSON"},
		{"body over 256 KB", good, jsonString(256*1024 + 1), "body is 262145 bytes, more than the 262144 allowed"},
	} {
		_, err := s.SubmitJob(context.Background(), &proto.SubmitJobRequest{Url: tc.url, Body: tc.body})
		assert.Equal(t, codes.InvalidArgument, status.Code(err), tc.name)
		assert.Equal(t, tc.want, status.Convert(err).Message(), tc.name)
	}
	assert.Empty(t, fsm.ListJobs())
}

func TestOnlyGetJobStatusReturnsTheBodyAndResult(t *testing.T) {
	s, _ := newLeaderMaster(t)
	id := assignJob(t, s)
	c := newWorkerClient(t, serve(t, s))
	get := func() (got, listed *proto.Job) {
		resp, err := s.GetJobStatus(context.Background(), &proto.GetJobStatusRequest{JobId: id})
		require.NoError(t, err)
		list, err := s.ListJobs(context.Background(), &proto.ListJobsRequest{})
		require.NoError(t, err)
		require.Len(t, list.Jobs, 1)
		return resp.Job, list.Jobs[0]
	}

	got, listed := get()
	assert.Equal(t, "https://receiver.test/hook", got.Url)
	assert.Equal(t, "{}", string(got.Body))
	assert.Equal(t, "https://receiver.test/hook", listed.Url)
	assert.Empty(t, listed.Body)

	require.NoError(t, c.ReportResult(testCtx(t), job.AttemptID{JobID: id, Attempt: 1}, &job.Result{Success: true, StatusCode: 202, DurationMs: 35}))

	got, listed = get()
	assert.Empty(t, got.Body, "dropped on completion")
	assert.True(t, protobuf.Equal(&proto.JobResult{Success: true, StatusCode: 202, DurationMs: 35}, got.Result), "got %v", got.Result)
	assert.Nil(t, listed.Result)
}

func TestSubmitAndRetryWakeTheScheduler(t *testing.T) {
	s, _ := newLeaderMaster(t)
	sched := s.scheduler.(*fakeScheduler)

	id := assignJob(t, s)
	assert.Equal(t, 1, sched.woken, "submitted")

	for attempt := int64(1); attempt <= 4; attempt++ {
		if attempt > 1 {
			_, err := s.applier.AssignJob(id, "worker-1")
			require.NoError(t, err)
		}
		require.NoError(t, s.applier.FailJob(job.AttemptID{JobID: id, Attempt: attempt}, "worker-1", "boom", 0))
	}
	_, err := s.RetryFromDLQ(context.Background(), &proto.RetryFromDLQRequest{JobId: id})
	require.NoError(t, err)
	assert.Equal(t, 2, sched.woken, "retried from the dead letter queue")
}

func TestOnlyAPendingJobShowsWhenItIsDue(t *testing.T) {
	s, fsm := newLeaderMaster(t)
	id := assignJob(t, s)
	shown := func() *timestamppb.Timestamp {
		resp, err := s.GetJobStatus(context.Background(), &proto.GetJobStatusRequest{JobId: id})
		require.NoError(t, err)
		return resp.Job.DueAt
	}
	assert.Nil(t, shown(), "assigned")

	require.NoError(t, s.applier.FailJob(job.AttemptID{JobID: id, Attempt: 1}, "worker-1", "boom", time.Hour))

	j, err := fsm.Job(id)
	require.NoError(t, err)
	assert.True(t, j.CompletedAt.Add(time.Hour).Equal(shown().AsTime()), "got %v", shown())
}

func TestSubmitJobDefaultsMaxAttemptsToConfig(t *testing.T) {
	s, fsm := newLeaderMaster(t)

	for _, tc := range []struct {
		requested int32
		want      int
	}{{0, 4}, {2, 2}} {
		req := submission()
		req.MaxAttempts = tc.requested
		resp, err := s.SubmitJob(context.Background(), req)
		require.NoError(t, err)

		j, err := fsm.Job(resp.JobId)
		require.NoError(t, err)
		assert.Equal(t, tc.want, j.MaxAttempts, "requested %d", tc.requested)
	}
}
