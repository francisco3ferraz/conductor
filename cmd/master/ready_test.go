package main

import (
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// raftNode starts a single Raft node. A bootstrapped one elects itself; one
// that is not bootstrapped waits to join a cluster and never knows a leader.
func raftNode(t *testing.T, bootstrap bool) *consensus.RaftNode {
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
		Bootstrap:         bootstrap,
		JoinAddr:          "127.0.0.1:1", // required without bootstrap; main sends the join, so nothing dials it
		HeartbeatTimeout:  500 * time.Millisecond,
		ElectionTimeout:   time.Second,
		SnapshotInterval:  time.Hour,
		SnapshotThreshold: 1000,
	}, fsm, zap.NewNop())
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Shutdown() })
	return node
}

func ready(node *consensus.RaftNode) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	readyHandler(zap.NewNop(), node)(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	return rec
}

func TestReadyOnceALeaderIsKnown(t *testing.T) {
	alone := ready(raftNode(t, false))
	assert.Equal(t, http.StatusServiceUnavailable, alone.Code)
	assert.Equal(t, "NOT READY", alone.Body.String())

	leader := raftNode(t, true)
	require.NoError(t, leader.WaitForLeader(5*time.Second))
	rec := ready(leader)
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "READY", rec.Body.String())
}
