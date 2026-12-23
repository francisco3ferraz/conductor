package rpc

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	proto "github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/config"
	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// newLeaderMaster returns a master on a single-node Raft cluster it leads,
// configured to give jobs 4 attempts by default.
func newLeaderMaster(t *testing.T) (*MasterServer, *consensus.FSM) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())

	fsm := consensus.NewFSM(metrics.NewMetricsWithRegistry(prometheus.NewRegistry(), "test"), zap.NewNop())
	node, err := consensus.NewRaftNode(&consensus.Config{
		NodeID:            "node-1",
		BindAddr:          addr,
		DataDir:           t.TempDir(),
		Bootstrap:         true,
		HeartbeatTimeout:  500 * time.Millisecond,
		ElectionTimeout:   time.Second,
		SnapshotInterval:  time.Hour,
		SnapshotThreshold: 1000,
	}, fsm, zap.NewNop())
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Shutdown() })
	require.NoError(t, node.WaitForLeader(5*time.Second))

	cfg := &config.Config{
		Raft:      config.RaftConfig{ApplyTimeout: time.Second},
		Scheduler: config.SchedulerConfig{MaxRetries: 4},
	}
	return NewMasterServer(node, fsm, cfg, insecure.NewCredentials(), zap.NewNop()), fsm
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

// fakeScheduler stands in for the workers.
type fakeScheduler struct {
	Scheduler
	workers, pending int
	onCancel         func(jobID, workerID string) error
}

func (f *fakeScheduler) GetWorkerCount() int     { return f.workers }
func (f *fakeScheduler) GetPendingJobCount() int { return f.pending }
func (f *fakeScheduler) CancelJobOnWorker(_ context.Context, jobID, workerID, _ string) error {
	return f.onCancel(jobID, workerID)
}

// assignJob submits a job allowing 4 attempts and assigns it to worker-1.
func assignJob(t *testing.T, s *MasterServer) string {
	t.Helper()
	resp, err := s.SubmitJob(context.Background(), &proto.SubmitJobRequest{Type: "test_sleep"})
	require.NoError(t, err)
	require.NoError(t, s.applier.AssignJob(resp.JobId, "worker-1"))
	return resp.JobId
}

// A cancelled worker reports "context canceled" as a failure, and that report
// can reach the master before the worker has even answered the cancel.
func TestCancelIsRecordedBeforeTheWorkerReportsFailure(t *testing.T) {
	s, fsm := newLeaderMaster(t)
	var reportErr error
	s.SetScheduler(&fakeScheduler{workers: 1, onCancel: func(jobID, workerID string) error {
		_, reportErr = s.ReportResult(context.Background(), &proto.ReportResultRequest{
			JobId: jobID, WorkerId: workerID, Result: &proto.JobResult{Error: "context canceled"},
		})
		return nil
	}})
	id := assignJob(t, s)

	resp, err := s.CancelJob(context.Background(), &proto.CancelJobRequest{JobId: id})

	require.NoError(t, err)
	assert.True(t, resp.Success)
	assert.Error(t, reportErr)
	j, err := fsm.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusCancelled, j.Status)
	assert.Equal(t, 0, j.RetryCount)
	assert.Empty(t, j.ErrorMessage)
}

func TestCancelSucceedsWhenTheWorkerCannotBeReached(t *testing.T) {
	s, fsm := newLeaderMaster(t)
	var told []string
	s.SetScheduler(&fakeScheduler{workers: 1, onCancel: func(_, workerID string) error {
		told = append(told, workerID)
		return errors.New("worker is down")
	}})
	id := assignJob(t, s)

	resp, err := s.CancelJob(context.Background(), &proto.CancelJobRequest{JobId: id})

	require.NoError(t, err)
	assert.True(t, resp.Success)
	assert.Equal(t, []string{"worker-1"}, told)
	j, err := fsm.GetJob(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusCancelled, j.Status)
}

func TestSubmitJobKeepsTheRequestedType(t *testing.T) {
	s, fsm := newLeaderMaster(t)

	for _, name := range []string{"image_processing", "web_scraping", "data_analysis", "test_sleep"} {
		resp, err := s.SubmitJob(context.Background(), &proto.SubmitJobRequest{Type: name})
		require.NoError(t, err, name)
		j, err := fsm.GetJob(resp.JobId)
		require.NoError(t, err, name)
		assert.Equal(t, name, j.Type.String())
	}
}

func TestSubmitJobRejectsUnknownType(t *testing.T) {
	s, fsm := newLeaderMaster(t)

	_, err := s.SubmitJob(context.Background(), &proto.SubmitJobRequest{Type: "mine_bitcoin"})

	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	assert.Empty(t, fsm.ListJobs())
}

func TestSubmitJobDefaultsMaxRetriesToConfig(t *testing.T) {
	s, fsm := newLeaderMaster(t)

	for _, tc := range []struct {
		requested int32
		want      int
	}{{0, 4}, {2, 2}} {
		resp, err := s.SubmitJob(context.Background(), &proto.SubmitJobRequest{Type: "data_analysis", MaxRetries: tc.requested})
		require.NoError(t, err)

		j, err := fsm.GetJob(resp.JobId)
		require.NoError(t, err)
		assert.Equal(t, tc.want, j.MaxRetries, "requested %d", tc.requested)
	}
}
