package consensus

import (
	"compress/gzip"
	"crypto/tls"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func nodeConfig(t *testing.T) *Config {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	return &Config{
		NodeID:            "node-1",
		BindAddr:          addr,
		AdvertiseAddr:     addr,
		DataDir:           t.TempDir(),
		HeartbeatTimeout:  500 * time.Millisecond,
		ElectionTimeout:   time.Second,
		SnapshotInterval:  time.Hour,
		SnapshotThreshold: 1000,
	}
}

// writeState leaves cfg.DataDir as a node that ran before would: a
// one-member cluster made of that node.
func writeState(t *testing.T, cfg *Config) {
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
		Servers: []raft.Server{{ID: raft.ServerID(cfg.NodeID), Address: raft.ServerAddress(cfg.AdvertiseAddr)}},
	}))
}

func TestNewRaftNodeRestartsFromExistingState(t *testing.T) {
	for name, bootstrap := range map[string]bool{"bootstrap node": true, "joined node without a join address": false} {
		t.Run(name, func(t *testing.T) {
			cfg := nodeConfig(t)
			cfg.Bootstrap = bootstrap
			writeState(t, cfg)

			node, err := NewRaftNode(cfg, newFSM(), zap.NewNop())
			require.NoError(t, err)
			t.Cleanup(func() { _ = node.Shutdown() })
			require.NoError(t, node.WaitForLeader(5*time.Second))
			assert.Equal(t, "node-1", node.LeaderID())
		})
	}
}

// A node listening on every interface must give the cluster its advertised
// address, both in the membership (what others dial) and in the messages it
// sends as leader (what followers report).
func TestRaftNodeAdvertisesItsAddress(t *testing.T) {
	for name, tlsConfig := range map[string]*tls.Config{"plain TCP": nil, "TLS": {}} {
		t.Run(name, func(t *testing.T) {
			cfg := nodeConfig(t)
			_, port, err := net.SplitHostPort(cfg.BindAddr)
			require.NoError(t, err)
			cfg.BindAddr = "0.0.0.0:" + port
			cfg.AdvertiseAddr = "127.0.0.2:" + port
			cfg.Bootstrap = true
			cfg.TLSConfig = tlsConfig

			node, err := NewRaftNode(cfg, newFSM(), zap.NewNop())
			require.NoError(t, err)
			t.Cleanup(func() { _ = node.Shutdown() })
			require.NoError(t, node.WaitForLeader(5*time.Second))

			assert.Equal(t, "127.0.0.2:"+port, node.Leader())
			members, err := node.Configuration()
			require.NoError(t, err)
			assert.Equal(t, []raft.Server{{ID: "node-1", Address: raft.ServerAddress("127.0.0.2:" + port)}}, members.Servers)
			isMember, err := node.IsMember()
			require.NoError(t, err)
			assert.True(t, isMember)
		})
	}
}

func TestNewRaftNodeRefusesToWaitForever(t *testing.T) {
	_, err := NewRaftNode(nodeConfig(t), newFSM(), zap.NewNop())
	assert.EqualError(t, err, "node has no Raft state, does not bootstrap a cluster and has no join address, so it can never become part of one")
}

func TestNewRaftNodeRefusesDataWithMaxRetries(t *testing.T) {
	const oldJob = `{"ID":"job-1","RetryCount":0,"MaxRetries":3}`
	for name, write := range map[string]func(t *testing.T, cfg *Config){
		"log": func(t *testing.T, cfg *Config) {
			logs, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft-log.db"))
			require.NoError(t, err)
			defer logs.Close()
			require.NoError(t, logs.StoreLog(&raft.Log{Index: 2, Term: 1, Type: raft.LogCommand,
				Data: []byte(`{"type":"submit_job","payload":{"job":` + oldJob + `}}`)}))
		},
		"snapshot": func(t *testing.T, cfg *Config) {
			snapshots, err := raft.NewFileSnapshotStore(cfg.DataDir, 2, io.Discard)
			require.NoError(t, err)
			sink, err := snapshots.Create(1, 1, 1, raft.Configuration{}, 1, nil)
			require.NoError(t, err)
			gz := gzip.NewWriter(sink)
			_, err = gz.Write([]byte(`{"jobs":{"job-1":` + oldJob + `},"workers":{},"dead_letter_queue":{}}`))
			require.NoError(t, err)
			require.NoError(t, gz.Close())
			require.NoError(t, sink.Close())
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := nodeConfig(t)
			cfg.Bootstrap = true
			writeState(t, cfg)
			write(t, cfg)

			_, err := NewRaftNode(cfg, newFSM(), zap.NewNop())
			assert.EqualError(t, err, "data directory "+cfg.DataDir+" holds jobs stored with MaxRetries, which is now MaxAttempts, and cannot be migrated: stop every master and delete its data directory, which deletes all jobs")
		})
	}
}

func TestNewRaftNodeReturnsBootstrapError(t *testing.T) {
	cfg := nodeConfig(t)
	cfg.Bootstrap = true
	cfg.AdvertiseAddr = ""
	cfg.TLSConfig = &tls.Config{} // the plain transport already refuses the address

	_, err := NewRaftNode(cfg, newFSM(), zap.NewNop())
	assert.ErrorContains(t, err, "failed to bootstrap cluster: empty address in configuration")
}
