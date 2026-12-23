// Command master runs one master node: it takes part in the Raft cluster, serves
// the gRPC API and, while it is the leader, schedules jobs on the workers.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/config"
	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/master"
	"github.com/francisco3ferraz/conductor/internal/metrics"
	"github.com/francisco3ferraz/conductor/internal/rpc"
	"github.com/francisco3ferraz/conductor/internal/scheduler"
	"github.com/francisco3ferraz/conductor/internal/security"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

func main() {
	cfg, err := config.Load("")
	if err == nil {
		err = cfg.ValidateMaster()
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to load config: %v\n", err)
		os.Exit(1)
	}

	logger, err := cfg.Log.NewLogger()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to initialize logger: %v\n", err)
		os.Exit(1)
	}
	defer logger.Sync()

	if err := run(cfg, logger); err != nil {
		logger.Fatal("Master node failed", zap.Error(err))
	}
}

// run returns once the node has been told to stop and has shut down.
func run(cfg *config.Config, logger *zap.Logger) error {
	logger.Info("Starting master node",
		zap.String("node_id", cfg.Cluster.NodeID),
		zap.String("bind_addr", cfg.Cluster.BindAddr),
		zap.Int("grpc_port", cfg.GRPC.MasterPort),
		zap.String("profile", string(cfg.Profile)),
	)

	authManager := security.NewAuthManager(&security.JWTConfig{
		SecretKey:       cfg.Security.JWT.SecretKey,
		Issuer:          cfg.Security.JWT.Issuer,
		Audience:        cfg.Security.JWT.Audience,
		SkipExpiry:      cfg.Security.JWT.SkipExpiry,
		DevelopmentMode: cfg.Profile == config.ProfileDevelopment,
	}, logger)
	grpcOpts := []grpc.ServerOption{
		rpc.ServerInterceptors(logger),
		grpc.ChainUnaryInterceptor(authManager.AuthInterceptor()),
	}

	// peerCreds secure every call this master makes to other nodes: joining,
	// forwarding to the leader, and pushing jobs to workers.
	peerCreds := insecure.NewCredentials()
	if cfg.Security.TLS.Enabled {
		certManager := security.NewCertManager(cfg.Security.TLS, logger)
		var err error
		if peerCreds, err = certManager.LoadOrGenerateClientTLS(); err != nil {
			return fmt.Errorf("failed to load TLS client credentials: %w", err)
		}
		serverCreds, err := certManager.LoadOrGenerateServerTLS()
		if err != nil {
			return fmt.Errorf("failed to load TLS server credentials: %w", err)
		}
		grpcOpts = append(grpcOpts, grpc.Creds(serverCreds))
		logger.Info("gRPC mTLS enabled")
	} else {
		logger.Warn("gRPC TLS DISABLED - NOT FOR PRODUCTION")
	}

	raftConfig, err := newRaftConfig(cfg, logger)
	if err != nil {
		return err
	}
	m := metrics.New(prometheus.DefaultRegisterer, "conductor")
	fsm := consensus.NewFSM(m, logger)
	raftNode, err := consensus.NewRaftNode(raftConfig, fsm, logger)
	if err != nil {
		return fmt.Errorf("failed to create Raft node: %w", err)
	}
	defer raftNode.Shutdown()
	m.ObserveCluster(fsm.JobCounts, raftNode.IsLeader)
	logger.Info("Raft node initialized",
		zap.String("node_id", raftConfig.NodeID),
		zap.String("bind_addr", raftConfig.BindAddr),
		zap.String("advertise_addr", raftConfig.AdvertiseAddr),
		zap.Bool("bootstrap", raftConfig.Bootstrap),
	)

	isMember, err := raftNode.IsMember()
	if err != nil {
		return fmt.Errorf("failed to read cluster membership: %w", err)
	}
	// A restarted member must not join again: the node at the join address may
	// be down or no longer the leader, and the join would fail.
	if !cfg.Cluster.Bootstrap && cfg.Cluster.JoinAddr != "" && !isMember {
		if err := joinCluster(raftConfig, authManager, peerCreds, logger); err != nil {
			return err
		}
	}

	// Not fatal: after a full restart the leader may need a node that is not up yet.
	if err := raftNode.WaitForLeader(30 * time.Second); err != nil {
		logger.Warn("No leader elected yet", zap.Error(err))
	} else {
		logger.Info("Leader elected", zap.String("leader", raftNode.Leader()))
	}

	sched := scheduler.New(raftNode, fsm, cfg, peerCreds, m, logger)
	grpcServer := grpc.NewServer(grpcOpts...)
	masterSvc := master.NewServer(raftNode, fsm, sched, cfg, peerCreds, logger)
	proto.RegisterMasterServiceServer(grpcServer, masterSvc)

	metricsServer := &http.Server{
		Addr:    fmt.Sprintf(":%d", cfg.Metrics.Port),
		Handler: promhttp.Handler(),
	}
	go func() {
		logger.Info("Starting Prometheus metrics server", zap.String("addr", metricsServer.Addr))
		if err := metricsServer.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			logger.Error("Metrics server error", zap.Error(err))
		}
	}()

	grpcListener, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.GRPC.MasterPort))
	if err != nil {
		return fmt.Errorf("failed to create gRPC listener: %w", err)
	}
	go func() {
		logger.Info("Starting gRPC server", zap.Stringer("addr", grpcListener.Addr()))
		if err := grpcServer.Serve(grpcListener); err != nil {
			logger.Error("gRPC server error", zap.Error(err))
		}
	}()

	schedCtx, schedCancel := context.WithCancel(context.Background())
	defer schedCancel()
	go sched.Start(schedCtx)

	mux := http.NewServeMux()
	mux.HandleFunc("/health", healthHandler(logger))
	mux.HandleFunc("/ready", readyHandler(logger, raftNode))
	mux.HandleFunc("/cluster/status", clusterStatusHandler(logger, raftNode))
	httpServer := &http.Server{
		Addr:    fmt.Sprintf(":%d", cfg.Cluster.HTTPPort),
		Handler: mux,
	}
	go func() {
		logger.Info("Starting HTTP server", zap.String("addr", httpServer.Addr))
		if err := httpServer.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			logger.Error("HTTP server error", zap.Error(err))
		}
	}()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	logger.Info("Master node is running. Press Ctrl+C to stop.")
	<-sigChan
	logger.Info("Shutting down master node...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sched.Stop()
	if err := masterSvc.Shutdown(); err != nil {
		logger.Error("Master service shutdown error", zap.Error(err))
	}
	grpcServer.GracefulStop()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("HTTP server shutdown error", zap.Error(err))
	}
	if err := metricsServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("Metrics server shutdown error", zap.Error(err))
	}

	logger.Info("Master node stopped")
	return nil
}

func newRaftConfig(cfg *config.Config, logger *zap.Logger) (*consensus.Config, error) {
	var tlsConfig *tls.Config
	if cfg.Security.RaftTLS.Enabled {
		var err error
		tlsConfig, err = security.NewCertManager(cfg.Security.RaftTLS, logger).LoadRaftTLSConfig()
		if err != nil {
			return nil, fmt.Errorf("failed to load Raft TLS config: %w", err)
		}
	}

	_, raftPort, err := net.SplitHostPort(cfg.Cluster.BindAddr)
	if err != nil {
		return nil, fmt.Errorf("invalid Raft bind address: %w", err)
	}
	return &consensus.Config{
		NodeID:            cfg.Cluster.NodeID,
		BindAddr:          cfg.Cluster.BindAddr,
		AdvertiseAddr:     net.JoinHostPort(cfg.Cluster.AdvertiseHost, raftPort),
		DataDir:           cfg.Cluster.RaftDir,
		Bootstrap:         cfg.Cluster.Bootstrap,
		JoinAddr:          cfg.Cluster.JoinAddr,
		HeartbeatTimeout:  cfg.Raft.HeartbeatTimeout,
		ElectionTimeout:   cfg.Raft.ElectionTimeout,
		SnapshotInterval:  cfg.Raft.SnapshotInterval,
		SnapshotThreshold: cfg.Raft.SnapshotThreshold,
		TLSConfig:         tlsConfig,
	}, nil
}

// joinCluster asks the leader at the join address to add this node.
func joinCluster(raftConfig *consensus.Config, authManager *security.AuthManager, creds credentials.TransportCredentials, logger *zap.Logger) error {
	logger.Info("Joining existing cluster", zap.String("join_addr", raftConfig.JoinAddr))

	conns := rpc.NewConnPool(creds)
	defer conns.Close()
	conn, err := conns.Get(raftConfig.JoinAddr)
	if err != nil {
		return fmt.Errorf("failed to connect to cluster: %w", err)
	}

	token, err := authManager.NodeToken(raftConfig.NodeID)
	if err != nil {
		return fmt.Errorf("failed to generate token for join: %w", err)
	}
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+token)
	resp, err := proto.NewMasterServiceClient(conn).JoinCluster(ctx, &proto.JoinClusterRequest{
		NodeId:  raftConfig.NodeID,
		Address: raftConfig.AdvertiseAddr,
	})
	if err != nil {
		return fmt.Errorf("failed to join cluster: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("join rejected: %s", resp.Message)
	}

	logger.Info("Successfully joined cluster", zap.String("leader", resp.Leader))
	return nil
}
