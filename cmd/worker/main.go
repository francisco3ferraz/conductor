// Command worker runs one worker node: it registers with the leading master and
// runs the jobs it is given.
package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/config"
	"github.com/francisco3ferraz/conductor/internal/rpc"
	"github.com/francisco3ferraz/conductor/internal/security"
	"github.com/francisco3ferraz/conductor/internal/worker"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func main() {
	cfg, err := config.Load("")
	if err == nil {
		err = cfg.ValidateWorker()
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
		logger.Fatal("Worker node failed", zap.Error(err))
	}
}

// run returns once the node has been told to stop and has shut down.
func run(cfg *config.Config, logger *zap.Logger) error {
	logger.Info("Starting worker node",
		zap.String("worker_id", cfg.Worker.WorkerID),
		zap.Strings("master_addrs", cfg.Worker.MasterAddrs),
		zap.Int("max_jobs", cfg.Worker.MaxConcurrentJobs),
	)

	// This server checks no token: with mTLS, only a node holding a certificate
	// from the cluster CA can push or cancel jobs here.
	var tlsCreds credentials.TransportCredentials
	serverOpts := []grpc.ServerOption{rpc.ServerInterceptors(logger)}
	if cfg.Security.TLS.Enabled {
		certManager := security.NewCertManager(cfg.Security.TLS, logger)
		var err error
		if tlsCreds, err = certManager.LoadOrGenerateClientTLS(); err != nil {
			return fmt.Errorf("failed to load TLS client credentials: %w", err)
		}
		serverCreds, err := certManager.LoadOrGenerateServerTLS()
		if err != nil {
			return fmt.Errorf("failed to load TLS server credentials: %w", err)
		}
		serverOpts = append(serverOpts, grpc.Creds(serverCreds))
		logger.Info("TLS enabled for master connection",
			zap.String("server_name", cfg.Security.TLS.ServerName),
			zap.Bool("skip_verify", cfg.Security.TLS.SkipVerify),
		)
	}

	// Workers share the masters' signing secret and issue their own tokens.
	authManager := security.NewAuthManager(&security.JWTConfig{
		SecretKey: cfg.Security.JWT.SecretKey,
		Issuer:    cfg.Security.JWT.Issuer,
		Audience:  cfg.Security.JWT.Audience,
	}, logger)

	workerClient, err := worker.NewClient(
		cfg.Worker.WorkerID,
		cfg.Worker.MasterAddrs,
		net.JoinHostPort(cfg.Worker.AdvertiseHost, strconv.Itoa(cfg.GRPC.WorkerPort)),
		int32(cfg.Worker.MaxConcurrentJobs),
		logger,
		tlsCreds,
		func() (string, error) { return authManager.NodeToken(cfg.Worker.WorkerID) },
	)
	if err != nil {
		return fmt.Errorf("failed to create worker client: %w", err)
	}
	defer workerClient.Close()

	// Long enough for an election to finish.
	regCtx, regCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer regCancel()
	if err := workerClient.Register(regCtx); err != nil {
		return fmt.Errorf("failed to register with master: %w", err)
	}

	jobQueue := worker.NewJobQueue(worker.NewExecutor(cfg.Worker.WorkerID, logger), workerClient, cfg.Worker.MaxConcurrentJobs, logger)
	jobQueue.Start()
	defer jobQueue.Stop()

	heartbeatCtx, heartbeatCancel := context.WithCancel(context.Background())
	defer heartbeatCancel()
	go workerClient.StartHeartbeat(heartbeatCtx, cfg.Worker.HeartbeatInterval, jobQueue)

	grpcServer := grpc.NewServer(serverOpts...)
	proto.RegisterWorkerServiceServer(grpcServer, worker.NewServer(jobQueue, logger))
	grpcListener, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.GRPC.WorkerPort))
	if err != nil {
		return fmt.Errorf("failed to create gRPC listener: %w", err)
	}
	go func() {
		logger.Info("Starting gRPC server", zap.Stringer("addr", grpcListener.Addr()))
		if err := grpcServer.Serve(grpcListener); err != nil {
			logger.Error("gRPC server error", zap.Error(err))
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/health", healthHandler(logger))
	mux.HandleFunc("/ready", readyHandler(logger, workerClient.Registered))
	httpServer := &http.Server{
		Addr:    fmt.Sprintf(":%d", cfg.Worker.HTTPPort),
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
	logger.Info("Worker node is running. Press Ctrl+C to stop.")
	<-sigChan
	logger.Info("Shutting down worker node...")

	jobsCtx, cancelJobs := context.WithTimeout(context.Background(), cfg.Worker.ShutdownDelay)
	defer cancelJobs()
	jobQueue.StopAccepting()
	announceCtx, cancelAnnounce := context.WithTimeout(jobsCtx, 5*time.Second)
	defer cancelAnnounce()
	if err := workerClient.Heartbeat(announceCtx, jobQueue); err != nil {
		logger.Error("Failed to tell the leader that this worker is stopping", zap.Error(err))
	}
	logger.Info("Waiting for held jobs", zap.Duration("at_most", cfg.Worker.ShutdownDelay))
	// Heartbeats go on meanwhile, or the leader would give these jobs away.
	jobQueue.Shutdown(jobsCtx)
	heartbeatCancel()

	httpCtx, cancelHTTP := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelHTTP()
	if err := httpServer.Shutdown(httpCtx); err != nil {
		logger.Error("HTTP server shutdown error", zap.Error(err))
	}

	grpcServer.GracefulStop()
	logger.Info("gRPC server stopped")

	// The worker does not deregister: the leader removes it once it has been
	// silent for the heartbeat timeout.
	workerClient.Close()
	logger.Info("Shutdown complete")
	return nil
}

func healthHandler(logger *zap.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte("OK")); err != nil {
			logger.Error("Failed to write health response", zap.Error(err))
		}
	}
}

// readyHandler reports ready while the worker is registered with the master
// it talks to: until it re-registers after switching masters, the leader
// will not assign it jobs.
func readyHandler(logger *zap.Logger, registered func() bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !registered() {
			w.WriteHeader(http.StatusServiceUnavailable)
			if _, err := w.Write([]byte("NOT READY")); err != nil {
				logger.Error("Failed to write not ready response", zap.Error(err))
			}
			return
		}
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte("READY")); err != nil {
			logger.Error("Failed to write ready response", zap.Error(err))
		}
	}
}
