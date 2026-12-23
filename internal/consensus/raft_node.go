package consensus

import (
	"bytes"
	"compress/gzip"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"go.uber.org/zap"
)

type RaftNode struct {
	raft      *raft.Raft
	config    *Config
	logger    *zap.Logger
	transport *raft.NetworkTransport
}

type Config struct {
	NodeID        string
	BindAddr      string
	AdvertiseAddr string // host:port other nodes reach this one at
	DataDir       string
	Bootstrap     bool
	JoinAddr      string

	HeartbeatTimeout time.Duration
	ElectionTimeout  time.Duration

	SnapshotInterval  time.Duration
	SnapshotThreshold uint64

	TLSConfig *tls.Config // nil: plain TCP
}

func NewRaftNode(cfg *Config, fsm *FSM, logger *zap.Logger) (*RaftNode, error) {
	rn := &RaftNode{
		config: cfg,
		logger: logger,
	}

	raftConfig := raft.DefaultConfig()
	raftConfig.LocalID = raft.ServerID(cfg.NodeID)
	raftConfig.HeartbeatTimeout = cfg.HeartbeatTimeout
	raftConfig.ElectionTimeout = cfg.ElectionTimeout
	raftConfig.SnapshotInterval = cfg.SnapshotInterval
	raftConfig.SnapshotThreshold = cfg.SnapshotThreshold

	if err := os.MkdirAll(cfg.DataDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create data directory: %w", err)
	}

	logStore, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft-log.db"))
	if err != nil {
		return nil, fmt.Errorf("failed to create log store: %w", err)
	}

	stableStore, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft-stable.db"))
	if err != nil {
		return nil, fmt.Errorf("failed to create stable store: %w", err)
	}

	snapshotStore, err := raft.NewFileSnapshotStore(cfg.DataDir, 2, os.Stderr)
	if err != nil {
		return nil, fmt.Errorf("failed to create snapshot store: %w", err)
	}

	old, err := storesMaxRetries(logStore, snapshotStore)
	if err != nil {
		return nil, fmt.Errorf("failed to check the format of the stored jobs: %w", err)
	}
	if old {
		return nil, fmt.Errorf("data directory %s holds jobs stored with MaxRetries, which is now MaxAttempts, and cannot be migrated: stop every master and delete its data directory, which deletes all jobs", cfg.DataDir)
	}

	advertise, err := net.ResolveTCPAddr("tcp", cfg.AdvertiseAddr)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve advertised address: %w", err)
	}

	var transport *raft.NetworkTransport
	if cfg.TLSConfig != nil {
		logger.Info("Raft: TLS encryption configured for cluster communication")

		streamLayer, err := newTLSStreamLayer(cfg.BindAddr, advertise, cfg.TLSConfig)
		if err != nil {
			return nil, fmt.Errorf("failed to create TLS stream layer: %w", err)
		}

		transport = raft.NewNetworkTransport(streamLayer, 3, 10*time.Second, os.Stderr)
	} else {
		logger.Warn("Raft: TLS encryption DISABLED - NOT FOR PRODUCTION")

		transport, err = raft.NewTCPTransport(cfg.BindAddr, advertise, 3, 10*time.Second, os.Stderr)
		if err != nil {
			return nil, fmt.Errorf("failed to create transport: %w", err)
		}
	}
	rn.transport = transport

	if cfg.Bootstrap {
		configuration := raft.Configuration{
			Servers: []raft.Server{
				{
					ID:      raft.ServerID(cfg.NodeID),
					Address: raft.ServerAddress(cfg.AdvertiseAddr),
				},
			},
		}
		err := raft.BootstrapCluster(raftConfig, logStore, stableStore, snapshotStore, transport, configuration)
		if err != nil && !errors.Is(err, raft.ErrCantBootstrap) {
			return nil, fmt.Errorf("failed to bootstrap cluster: %w", err)
		}
	} else if cfg.JoinAddr == "" {
		hasState, err := raft.HasExistingState(logStore, stableStore, snapshotStore)
		if err != nil {
			return nil, fmt.Errorf("failed to check for existing Raft state: %w", err)
		}
		if !hasState {
			return nil, errors.New("node has no Raft state, does not bootstrap a cluster and has no join address, so it can never become part of one")
		}
	}

	ra, err := raft.NewRaft(raftConfig, fsm, logStore, stableStore, snapshotStore, transport)
	if err != nil {
		return nil, fmt.Errorf("failed to create raft: %w", err)
	}
	rn.raft = ra

	return rn, nil
}

// storesMaxRetries reports whether any stored job uses the old name of
// MaxAttempts. Such a job would load with no attempts allowed.
func storesMaxRetries(logs raft.LogStore, snapshots raft.SnapshotStore) (bool, error) {
	// Quotes inside a JSON string are escaped, so only a field name matches.
	field := []byte(`"MaxRetries":`)

	first, err := logs.FirstIndex()
	if err != nil {
		return false, err
	}
	last, err := logs.LastIndex()
	if err != nil {
		return false, err
	}
	for i := max(first, 1); i <= last; i++ { // both are 0 in an empty log
		var entry raft.Log
		if err := logs.GetLog(i, &entry); err != nil {
			return false, fmt.Errorf("log entry %d: %w", i, err)
		}
		if bytes.Contains(entry.Data, field) {
			return true, nil
		}
	}

	metas, err := snapshots.List()
	if err != nil {
		return false, err
	}
	for _, meta := range metas {
		state, err := readSnapshot(snapshots, meta.ID)
		if err != nil {
			return false, fmt.Errorf("snapshot %s: %w", meta.ID, err)
		}
		if bytes.Contains(state, field) {
			return true, nil
		}
	}
	return false, nil
}

func readSnapshot(snapshots raft.SnapshotStore, id string) ([]byte, error) {
	_, rc, err := snapshots.Open(id)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	gz, err := gzip.NewReader(rc)
	if err != nil {
		return nil, err
	}
	return io.ReadAll(gz)
}

// IsMember reports whether the cluster membership this node last stored lists
// it at its advertised address. If so, it needs no join after a restart.
func (rn *RaftNode) IsMember() (bool, error) {
	configuration, err := rn.Configuration()
	if err != nil {
		return false, err
	}
	return slices.ContainsFunc(configuration.Servers, func(s raft.Server) bool {
		return s.ID == raft.ServerID(rn.config.NodeID) && s.Address == raft.ServerAddress(rn.config.AdvertiseAddr)
	}), nil
}

// ErrRejected marks a command that Raft committed but the FSM refused, so
// sending it again is refused again. Any other Apply error is Raft's own.
var ErrRejected = errors.New("command rejected by state machine")

func (rn *RaftNode) Apply(cmd []byte, timeout time.Duration) (any, error) {
	future := rn.raft.Apply(cmd, timeout)
	if err := future.Error(); err != nil {
		return nil, fmt.Errorf("failed to apply command: %w", err)
	}
	if err, ok := future.Response().(error); ok {
		return nil, fmt.Errorf("%w: %w", ErrRejected, err)
	}
	return future.Response(), nil
}

func (rn *RaftNode) IsLeader() bool {
	return rn.raft.State() == raft.Leader
}

// Term returns the current Raft term. A node that loses leadership and wins it
// back leads in a later term.
func (rn *RaftNode) Term() uint64 {
	return rn.raft.CurrentTerm()
}

// Leader returns the leader's Raft address, not its gRPC one, or "" if none is
// known.
func (rn *RaftNode) Leader() string {
	return string(rn.raft.Leader())
}

// LeaderID returns "" if no leader is known.
func (rn *RaftNode) LeaderID() string {
	_, id := rn.raft.LeaderWithID()
	return string(id)
}

// LeaderCh delivers true when this node becomes leader and false when it
// stops being leader. Raft has one such channel, so only one caller may read it.
func (rn *RaftNode) LeaderCh() <-chan bool {
	return rn.raft.LeaderCh()
}

func (rn *RaftNode) NodeID() string {
	return rn.config.NodeID
}

func (rn *RaftNode) Shutdown() error {
	rn.logger.Info("Shutting down Raft node")

	future := rn.raft.Shutdown()
	if err := future.Error(); err != nil {
		return fmt.Errorf("failed to shutdown raft: %w", err)
	}

	if err := rn.transport.Close(); err != nil {
		return fmt.Errorf("failed to close transport: %w", err)
	}

	return nil
}

func (rn *RaftNode) Stats() map[string]string {
	return rn.raft.Stats()
}

func (rn *RaftNode) WaitForLeader(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		if rn.Leader() != "" {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}

	return fmt.Errorf("no leader elected within timeout")
}

func (rn *RaftNode) AddVoter(id, address string, prevIndex uint64, timeout time.Duration) error {
	rn.logger.Info("Adding voter to cluster",
		zap.String("node_id", id),
		zap.String("address", address),
	)

	future := rn.raft.AddVoter(raft.ServerID(id), raft.ServerAddress(address), prevIndex, timeout)
	if err := future.Error(); err != nil {
		return fmt.Errorf("failed to add voter: %w", err)
	}

	return nil
}

func (rn *RaftNode) Configuration() (raft.Configuration, error) {
	future := rn.raft.GetConfiguration()
	if err := future.Error(); err != nil {
		return raft.Configuration{}, fmt.Errorf("failed to get configuration: %w", err)
	}

	return future.Configuration(), nil
}

func (rn *RaftNode) State() raft.RaftState {
	return rn.raft.State()
}

// Barrier waits until this leader's FSM has applied every write made before the
// call.
func (rn *RaftNode) Barrier(timeout time.Duration) error {
	future := rn.raft.Barrier(timeout)
	if err := future.Error(); err != nil {
		return fmt.Errorf("barrier failed: %w", err)
	}
	return nil
}

// tlsStreamLayer implements raft.StreamLayer.
type tlsStreamLayer struct {
	listener  net.Listener
	advertise net.Addr
	tlsConfig *tls.Config
}

func newTLSStreamLayer(bindAddr string, advertise net.Addr, tlsConfig *tls.Config) (*tlsStreamLayer, error) {
	listener, err := net.Listen("tcp", bindAddr)
	if err != nil {
		return nil, fmt.Errorf("failed to create listener: %w", err)
	}

	tlsListener := tls.NewListener(listener, tlsConfig)

	return &tlsStreamLayer{
		listener:  tlsListener,
		advertise: advertise,
		tlsConfig: tlsConfig,
	}, nil
}

func (t *tlsStreamLayer) Accept() (net.Conn, error) {
	return t.listener.Accept()
}

func (t *tlsStreamLayer) Close() error {
	return t.listener.Close()
}

// Addr returns the address Raft gives other nodes as this node's own.
func (t *tlsStreamLayer) Addr() net.Addr {
	return t.advertise
}

func (t *tlsStreamLayer) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: timeout}
	return tls.DialWithDialer(dialer, "tcp", string(address), t.tlsConfig)
}
