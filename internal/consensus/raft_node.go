package consensus

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"go.uber.org/zap"
)

// RaftNode wraps the HashiCorp Raft implementation
type RaftNode struct {
	raft      *raft.Raft
	config    *Config
	logger    *zap.Logger
	transport *raft.NetworkTransport
}

// Config holds Raft node configuration
type Config struct {
	NodeID        string
	BindAddr      string
	AdvertiseAddr string // host:port other nodes reach this one at
	DataDir       string
	Bootstrap     bool
	JoinAddr      string // The caller sends the join; here it only tells that one will come

	// Raft timeouts
	HeartbeatTimeout time.Duration
	ElectionTimeout  time.Duration

	// Snapshot config
	SnapshotInterval  time.Duration
	SnapshotThreshold uint64

	// TLS config for Raft communication
	TLSConfig *tls.Config
}

// NewRaftNode creates a new Raft node
func NewRaftNode(cfg *Config, fsm *FSM, logger *zap.Logger) (*RaftNode, error) {
	if logger == nil {
		return nil, fmt.Errorf("logger is required")
	}

	rn := &RaftNode{
		config: cfg,
		logger: logger,
	}

	// Set up Raft configuration
	raftConfig := raft.DefaultConfig()
	raftConfig.LocalID = raft.ServerID(cfg.NodeID)
	raftConfig.HeartbeatTimeout = cfg.HeartbeatTimeout
	raftConfig.ElectionTimeout = cfg.ElectionTimeout
	raftConfig.SnapshotInterval = cfg.SnapshotInterval
	raftConfig.SnapshotThreshold = cfg.SnapshotThreshold

	// Create data directory
	if err := os.MkdirAll(cfg.DataDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create data directory: %w", err)
	}

	// Set up log store using BoltDB
	logStore, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft-log.db"))
	if err != nil {
		return nil, fmt.Errorf("failed to create log store: %w", err)
	}

	// Set up stable store (also BoltDB)
	stableStore, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft-stable.db"))
	if err != nil {
		return nil, fmt.Errorf("failed to create stable store: %w", err)
	}

	// Set up snapshot store
	snapshotStore, err := raft.NewFileSnapshotStore(cfg.DataDir, 2, os.Stderr)
	if err != nil {
		return nil, fmt.Errorf("failed to create snapshot store: %w", err)
	}

	// Set up transport with TLS support
	advertise, err := net.ResolveTCPAddr("tcp", cfg.AdvertiseAddr)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve advertised address: %w", err)
	}

	var transport *raft.NetworkTransport
	if cfg.TLSConfig != nil {
		logger.Info("Raft: TLS encryption configured for cluster communication")

		// Create TLS stream layer
		streamLayer, err := newTLSStreamLayer(cfg.BindAddr, advertise, cfg.TLSConfig)
		if err != nil {
			return nil, fmt.Errorf("failed to create TLS stream layer: %w", err)
		}

		// Create network transport with TLS stream layer
		transport = raft.NewNetworkTransport(streamLayer, 3, 10*time.Second, os.Stderr)
	} else {
		logger.Warn("Raft: TLS encryption DISABLED - NOT FOR PRODUCTION")

		// Create standard TCP transport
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
		// A restarted node keeps the bootstrap setting but already has its state.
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

// IsMember reports whether the cluster membership this node last stored lists
// it at its advertised address. If so, it needs no join after a restart.
func (rn *RaftNode) IsMember() (bool, error) {
	configuration, err := rn.GetConfiguration()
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

// Apply applies a command to the Raft log and returns the FSM's response
func (rn *RaftNode) Apply(cmd []byte, timeout time.Duration) (any, error) {
	future := rn.raft.Apply(cmd, timeout)
	if err := future.Error(); err != nil {
		return nil, fmt.Errorf("failed to apply command: %w", err)
	}
	// Raft committed the entry; the FSM reports a refused command (unknown
	// job, invalid state change) through its response.
	if err, ok := future.Response().(error); ok {
		return nil, fmt.Errorf("%w: %w", ErrRejected, err)
	}
	return future.Response(), nil
}

// IsLeader returns true if this node is the leader
func (rn *RaftNode) IsLeader() bool {
	return rn.raft.State() == raft.Leader
}

// Term returns the current Raft term. A node that loses leadership and wins it
// back leads in a later term.
func (rn *RaftNode) Term() uint64 {
	return rn.raft.CurrentTerm()
}

// Leader returns the address of the current leader
func (rn *RaftNode) Leader() string {
	return string(rn.raft.Leader())
}

// LeaderID returns the node ID of the current leader, or "" if none is known
func (rn *RaftNode) LeaderID() string {
	_, id := rn.raft.LeaderWithID()
	return string(id)
}

// LeaderCh delivers true when this node becomes leader and false when it
// stops being leader. Raft has one such channel, so only one caller may read it.
func (rn *RaftNode) LeaderCh() <-chan bool {
	return rn.raft.LeaderCh()
}

// NodeID returns the node ID of this Raft node
func (rn *RaftNode) NodeID() string {
	return rn.config.NodeID
}

// Shutdown gracefully shuts down the Raft node
func (rn *RaftNode) Shutdown() error {
	rn.logger.Info("Shutting down Raft node")

	future := rn.raft.Shutdown()
	if err := future.Error(); err != nil {
		return fmt.Errorf("failed to shutdown raft: %w", err)
	}

	if rn.transport != nil {
		if err := rn.transport.Close(); err != nil {
			return fmt.Errorf("failed to close transport: %w", err)
		}
	}

	return nil
}

// Stats returns Raft statistics
func (rn *RaftNode) Stats() map[string]string {
	return rn.raft.Stats()
}

// WaitForLeader waits for a leader to be elected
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

// AddVoter adds a new voting member to the Raft cluster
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

// GetConfiguration returns the current Raft cluster configuration
func (rn *RaftNode) GetConfiguration() (raft.Configuration, error) {
	future := rn.raft.GetConfiguration()
	if err := future.Error(); err != nil {
		return raft.Configuration{}, fmt.Errorf("failed to get configuration: %w", err)
	}

	return future.Configuration(), nil
}

// State returns the current Raft state
func (rn *RaftNode) State() raft.RaftState {
	return rn.raft.State()
}

// Barrier ensures all preceding operations are applied before returning
// This is useful for read-your-writes consistency
func (rn *RaftNode) Barrier(timeout time.Duration) error {
	future := rn.raft.Barrier(timeout)
	if err := future.Error(); err != nil {
		return fmt.Errorf("barrier failed: %w", err)
	}
	return nil
}

// tlsStreamLayer implements raft.StreamLayer with TLS support
type tlsStreamLayer struct {
	listener  net.Listener
	advertise net.Addr
	tlsConfig *tls.Config
}

// newTLSStreamLayer creates a new TLS-enabled stream layer
func newTLSStreamLayer(bindAddr string, advertise net.Addr, tlsConfig *tls.Config) (*tlsStreamLayer, error) {
	listener, err := net.Listen("tcp", bindAddr)
	if err != nil {
		return nil, fmt.Errorf("failed to create listener: %w", err)
	}

	// Wrap with TLS listener
	tlsListener := tls.NewListener(listener, tlsConfig)

	return &tlsStreamLayer{
		listener:  tlsListener,
		advertise: advertise,
		tlsConfig: tlsConfig,
	}, nil
}

// Accept waits for and returns the next connection to the listener
func (t *tlsStreamLayer) Accept() (net.Conn, error) {
	return t.listener.Accept()
}

// Close closes the listener
func (t *tlsStreamLayer) Close() error {
	return t.listener.Close()
}

// Addr returns the address Raft gives other nodes as this node's own.
func (t *tlsStreamLayer) Addr() net.Addr {
	return t.advertise
}

// Dial creates an outgoing TLS connection
func (t *tlsStreamLayer) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: timeout}
	return tls.DialWithDialer(dialer, "tcp", string(address), t.tlsConfig)
}
