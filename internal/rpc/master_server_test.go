package rpc

import (
	"context"
	"net"
	"testing"
	"time"

	proto "github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/config"
	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/metrics"
	"github.com/francisco3ferraz/conductor/internal/storage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	protobuf "google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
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
		AdvertiseAddr:     addr,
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
	return NewMasterServer(node, fsm, nil, cfg, insecure.NewCredentials(), zap.NewNop()), fsm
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
	require.NoError(t, s.applier.RegisterWorker(&storage.WorkerInfo{ID: "worker-1", Address: "10.0.0.5:9001", MaxConcurrentJobs: 4}))
	at := time.Date(2026, 12, 20, 10, 30, 0, 0, time.UTC)

	for _, tc := range []struct {
		name      string
		scheduler fakeLoads
		want      *proto.WorkerInfo
	}{
		{"leader", fakeLoads{activeJobs: map[string]int{"worker-1": 3}, heartbeat: at},
			&proto.WorkerInfo{Id: "worker-1", Address: "10.0.0.5:9001", MaxConcurrentJobs: 4, Status: "active", ActiveJobs: 3, LastHeartbeat: timestamppb.New(at)}},
		{"follower", fakeLoads{},
			&proto.WorkerInfo{Id: "worker-1", Address: "10.0.0.5:9001", MaxConcurrentJobs: 4, Status: "active"}},
	} {
		s.scheduler = tc.scheduler
		resp, err := s.ListWorkers(context.Background(), &proto.ListWorkersRequest{})
		require.NoError(t, err)
		require.Len(t, resp.Workers, 1, tc.name)
		assert.Equal(t, int32(1), resp.Total, tc.name)
		assert.True(t, protobuf.Equal(tc.want, resp.Workers[0]), "%s: got %v, want %v", tc.name, resp.Workers[0], tc.want)
	}
}

func TestClusterHealthCountsRegisteredWorkers(t *testing.T) {
	s, _ := newLeaderMaster(t)
	for _, id := range []string{"worker-1", "worker-2", "worker-3"} {
		require.NoError(t, s.applier.RegisterWorker(&storage.WorkerInfo{ID: id, MaxConcurrentJobs: 4}))
	}
	require.NoError(t, s.applier.RemoveWorker("worker-3"))

	resp, err := s.GetClusterHealth(context.Background(), &proto.GetClusterHealthRequest{})
	require.NoError(t, err)

	assert.Equal(t, int32(2), resp.WorkerCount)
	assert.Equal(t, int32(2), resp.ActiveWorkerCount)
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
