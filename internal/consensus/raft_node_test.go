package consensus_test

import (
	"crypto/tls"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func nodeConfig(t *testing.T) *consensus.Config {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	return &consensus.Config{
		NodeID:            "node-1",
		BindAddr:          addr,
		DataDir:           t.TempDir(),
		HeartbeatTimeout:  500 * time.Millisecond,
		ElectionTimeout:   time.Second,
		SnapshotInterval:  time.Hour,
		SnapshotThreshold: 1000,
	}
}

// writeState leaves cfg.DataDir as a node that ran before would: a
// one-member cluster made of that node.
func writeState(t *testing.T, cfg *consensus.Config) {
	t.Helper()
	logs, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft-log.db"))
	require.NoError(t, err)
	defer logs.Close()
	stable, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft-stable.db"))
	require.NoError(t, err)
	defer stable.Close()
	snapshots, err := raft.NewFileSnapshotStore(cfg.DataDir, 2, io.Discard)
	require.NoError(t, err)

	raftCfg := raft.DefaultConfig()
	raftCfg.LocalID = raft.ServerID(cfg.NodeID)
	require.NoError(t, raft.BootstrapCluster(raftCfg, logs, stable, snapshots, nil, raft.Configuration{
		Servers: []raft.Server{{ID: raft.ServerID(cfg.NodeID), Address: raft.ServerAddress(cfg.BindAddr)}},
	}))
}

func TestNewRaftNodeRestartsFromExistingState(t *testing.T) {
	for name, bootstrap := range map[string]bool{"bootstrap node": true, "joined node without a join address": false} {
		t.Run(name, func(t *testing.T) {
			cfg := nodeConfig(t)
			cfg.Bootstrap = bootstrap
			writeState(t, cfg)

			node, err := consensus.NewRaftNode(cfg, newFSM(), zap.NewNop())
			require.NoError(t, err)
			t.Cleanup(func() { _ = node.Shutdown() })
			require.NoError(t, node.WaitForLeader(5*time.Second))
			assert.Equal(t, "node-1", node.LeaderID())
		})
	}
}

func TestNewRaftNodeRefusesToWaitForever(t *testing.T) {
	_, err := consensus.NewRaftNode(nodeConfig(t), newFSM(), zap.NewNop())
	assert.EqualError(t, err, "node has no Raft state, does not bootstrap a cluster and has no join address, so it can never become part of one")
}

func TestNewRaftNodeReturnsBootstrapError(t *testing.T) {
	cfg := nodeConfig(t)
	cfg.Bootstrap = true
	cfg.BindAddr = ""
	cfg.TLSConfig = &tls.Config{} // the plain transport already refuses the address

	_, err := consensus.NewRaftNode(cfg, newFSM(), zap.NewNop())
	assert.ErrorContains(t, err, "failed to bootstrap cluster: empty address in configuration")
}
