package consensus_test

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/metrics"
	"github.com/hashicorp/raft"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func newFSM() *consensus.FSM {
	m := metrics.NewMetricsWithRegistry(prometheus.NewRegistry(), "test")
	return consensus.NewFSM(context.Background(), m, zap.NewNop())
}

func applySetLeader(t *testing.T, fsm *consensus.FSM, nodeID, grpcAddr string) {
	t.Helper()
	payload, err := json.Marshal(consensus.SetLeaderPayload{NodeID: nodeID, GRPCAddr: grpcAddr})
	require.NoError(t, err)
	data, err := json.Marshal(consensus.Command{Type: consensus.CommandSetLeader, Payload: payload})
	require.NoError(t, err)
	require.Nil(t, fsm.Apply(&raft.Log{Data: data}))
}

func TestLeaderGRPCAddr(t *testing.T) {
	fsm := newFSM()
	assert.Equal(t, "", fsm.LeaderGRPCAddr("master-1"), "nothing announced yet")

	applySetLeader(t, fsm, "master-1", "localhost:9000")
	assert.Equal(t, "localhost:9000", fsm.LeaderGRPCAddr("master-1"))
	assert.Equal(t, "", fsm.LeaderGRPCAddr("master-2"), "master-2 won an election but has not announced yet")
	assert.Equal(t, "", fsm.LeaderGRPCAddr(""), "no leader known")

	applySetLeader(t, fsm, "master-2", "localhost:9002")
	assert.Equal(t, "localhost:9002", fsm.LeaderGRPCAddr("master-2"))
	assert.Equal(t, "", fsm.LeaderGRPCAddr("master-1"))
}

func TestSnapshotKeepsLeaderGRPCAddr(t *testing.T) {
	fsm1 := newFSM()
	applySetLeader(t, fsm1, "master-1", "localhost:9000")

	snapshot, err := fsm1.CreateSnapshot()
	require.NoError(t, err)
	sink := &mockSnapshotSink{buf: &bytes.Buffer{}}
	require.NoError(t, snapshot.Persist(sink))

	fsm2 := newFSM()
	require.NoError(t, fsm2.RestoreFromSnapshot(&mockReadCloser{Reader: bytes.NewReader(sink.buf.Bytes())}))
	assert.Equal(t, "localhost:9000", fsm2.LeaderGRPCAddr("master-1"))
}
