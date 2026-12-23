package rpc

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	proto "github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/worker"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	// attemptTimeout bounds one call to one master, so a hung master is
	// treated like an unreachable one.
	attemptTimeout = 5 * time.Second
	// retryDelay spaces out attempts while the masters elect a leader.
	retryDelay = 500 * time.Millisecond
)

// WorkerClient is the worker's connection to the masters. Only the leader
// accepts worker calls, so it follows the leader: when the current master is
// unreachable or says it is not the leader, it moves to the leader that master
// named, or else to the next master in its list, and registers there again.
type WorkerClient struct {
	workerID      string
	masterAddrs   []string
	advertiseAddr string
	maxJobs       int32
	dialOpts      []grpc.DialOption
	logger        *zap.Logger

	mu           sync.Mutex
	addr         string // master all calls go to
	conn         *grpc.ClientConn
	registeredAt string // master this worker last registered with
}

// reply is what a master's answer says about where worker calls belong.
type reply struct {
	notLeader  bool
	leaderAddr string
}

// NewWorkerClient creates a new worker client with optional TLS and JWT credentials
// If tlsCreds is nil, insecure connection is used
// If jwtToken is non-empty, JWT authentication is enabled
func NewWorkerClient(workerID string, masterAddrs []string, advertiseAddr string, maxJobs int32, logger *zap.Logger, tlsCreds credentials.TransportCredentials, jwtToken string) (*WorkerClient, error) {
	if len(masterAddrs) == 0 {
		return nil, fmt.Errorf("no master addresses: set MASTER_ADDRS")
	}

	// Skips a slow DNS lookup, as in ConnPool.
	dialOpts := []grpc.DialOption{grpc.WithDisableServiceConfig()}
	if tlsCreds != nil {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(tlsCreds))
		logger.Info("Using TLS for master connection")
	} else {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
		logger.Warn("Using insecure connection to master - NOT FOR PRODUCTION")
	}

	if jwtToken != "" {
		// Allow insecure only when TLS is not enabled (dev mode)
		allowInsecure := tlsCreds == nil
		dialOpts = append(dialOpts, grpc.WithPerRPCCredentials(NewJWTCredentials(jwtToken, allowInsecure)))
		logger.Info("JWT authentication enabled for master connection")
	} else {
		logger.Warn("No JWT token provided - masters outside development mode will reject this worker")
	}

	conn, err := grpc.NewClient(masterAddrs[0], dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to master %s: %w", masterAddrs[0], err)
	}

	return &WorkerClient{
		workerID:      workerID,
		masterAddrs:   masterAddrs,
		advertiseAddr: advertiseAddr,
		maxJobs:       maxJobs,
		dialOpts:      dialOpts,
		logger:        logger,
		addr:          masterAddrs[0],
		conn:          conn,
	}, nil
}

// Close closes the connection to master
func (w *WorkerClient) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.conn.Close()
}

// Register finds the leader and registers this worker with it.
func (w *WorkerClient) Register(ctx context.Context) error {
	return w.call(ctx, "register", func(context.Context, proto.MasterServiceClient) (reply, error) {
		return reply{}, nil
	})
}

// StartHeartbeat sends a heartbeat to the leader every interval until ctx
// ends. Each one lists the attempts jobs holds, so the leader can re-queue jobs
// it assigned here that never arrived, and the ones it is running, so the
// leader can record them as running. Attempts the leader says are over are
// cancelled.
func (w *WorkerClient) StartHeartbeat(ctx context.Context, interval time.Duration, jobs *worker.JobQueue) {
	heartbeat := func(ctx context.Context, req *proto.HeartbeatRequest) error {
		ended, err := w.sendHeartbeat(ctx, req)
		for _, a := range ended {
			jobs.Cancel(job.AttemptID{JobID: a.JobId, Attempt: a.Attempt})
		}
		return err
	}
	worker.NewHeartbeatSender(w.workerID, heartbeat, interval, jobs.Held, jobs.Running, w.logger).Start(ctx)
}

// ReportResult delivers a job's result to the leader. It keeps trying across
// leader changes until ctx ends, because a result that is not delivered
// leaves the job assigned to this worker for good.
func (w *WorkerClient) ReportResult(ctx context.Context, id job.AttemptID, result *job.Result) error {
	w.logger.Info("Reporting job result",
		zap.String("job_id", id.JobID),
		zap.Int64("attempt", id.Attempt),
		zap.Bool("success", result.Success),
		zap.Int64("duration_ms", result.DurationMs),
	)
	req := &proto.ReportResultRequest{
		JobId:    id.JobID,
		Attempt:  id.Attempt,
		WorkerId: w.workerID,
		Result: &proto.JobResult{
			Success:    result.Success,
			Output:     result.Output,
			Error:      result.Error,
			DurationMs: result.DurationMs,
		},
	}
	return w.call(ctx, "report result", func(ctx context.Context, c proto.MasterServiceClient) (reply, error) {
		resp, err := c.ReportResult(ctx, req)
		if err != nil {
			return reply{}, err
		}
		if resp.NotLeader {
			return reply{notLeader: true, leaderAddr: resp.LeaderAddr}, nil
		}
		if !resp.Success {
			return reply{}, fmt.Errorf("result for job %s rejected: %s", id.JobID, resp.Message)
		}
		return reply{}, nil
	})
}

// sendHeartbeat returns the held attempts that the leader says are over.
func (w *WorkerClient) sendHeartbeat(ctx context.Context, req *proto.HeartbeatRequest) (ended []*proto.JobAttempt, err error) {
	err = w.call(ctx, "heartbeat", func(ctx context.Context, c proto.MasterServiceClient) (reply, error) {
		resp, err := c.Heartbeat(ctx, req)
		if status.Code(err) == codes.NotFound {
			// The leader removed this worker while it was silent, for example
			// paused, and will not give it jobs until it registers again.
			w.logger.Warn("Leader no longer lists this worker, registering again")
			if r, err := w.register(ctx, c); err != nil || r.notLeader {
				return r, err
			}
			resp, err = c.Heartbeat(ctx, req)
		}
		if err != nil {
			return reply{}, err
		}
		ended = resp.Ended
		return reply{notLeader: resp.NotLeader, leaderAddr: resp.LeaderAddr}, nil
	})
	return ended, err
}

func (w *WorkerClient) register(ctx context.Context, c proto.MasterServiceClient) (reply, error) {
	resp, err := c.RegisterWorker(ctx, &proto.RegisterWorkerRequest{
		WorkerId:          w.workerID,
		Address:           w.advertiseAddr,
		MaxConcurrentJobs: w.maxJobs,
	})
	if err != nil {
		return reply{}, err
	}
	if resp.NotLeader {
		return reply{notLeader: true, leaderAddr: resp.LeaderAddr}, nil
	}
	if !resp.Success {
		return reply{}, fmt.Errorf("registration rejected: %s", resp.Message)
	}
	return reply{}, nil
}

// call runs rpc on the leader, registering with that leader first if this
// worker has not yet. While masters are unreachable or not leading it moves
// to another master and tries again, until ctx ends.
func (w *WorkerClient) call(ctx context.Context, name string, rpc func(context.Context, proto.MasterServiceClient) (reply, error)) error {
	for {
		addr, client, registered := w.current()

		var r reply
		var err error
		if !registered {
			r, err = attempt(ctx, client, w.register)
			if err == nil && !r.notLeader {
				w.markRegistered(addr)
				w.logger.Info("Registered with leader", zap.String("master", addr))
			}
		}
		if err == nil && !r.notLeader {
			r, err = attempt(ctx, client, rpc)
			if err == nil && !r.notLeader {
				return nil
			}
		}
		if err != nil && !unreachable(err) && !connReplaced(ctx, err) {
			return fmt.Errorf("%s via %s: %w", name, addr, err)
		}

		w.logger.Warn("Master cannot take worker calls, trying another",
			zap.String("call", name),
			zap.String("master", addr),
			zap.String("leader_hint", r.leaderAddr),
			zap.Error(err),
		)
		if err := w.switchMaster(addr, r.leaderAddr); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s: no leader reached: %w", name, ctx.Err())
		case <-time.After(retryDelay):
		}
	}
}

func attempt(ctx context.Context, client proto.MasterServiceClient, rpc func(context.Context, proto.MasterServiceClient) (reply, error)) (reply, error) {
	ctx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	return rpc(ctx, client)
}

// unreachable reports whether err means the master is down or hung, as
// opposed to the master refusing the call.
func unreachable(err error) bool {
	code := status.Code(err)
	return code == codes.Unavailable || code == codes.DeadlineExceeded
}

// connReplaced reports whether err came from another call closing this
// call's connection while switching masters: the call was cancelled, but not
// by its own context.
func connReplaced(ctx context.Context, err error) bool {
	return status.Code(err) == codes.Canceled && ctx.Err() == nil
}

func (w *WorkerClient) current() (addr string, client proto.MasterServiceClient, registered bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.addr, proto.NewMasterServiceClient(w.conn), w.registeredAt == w.addr
}

// Registered reports whether the master the worker currently talks to has
// accepted its registration, so it can be assigned jobs.
func (w *WorkerClient) Registered() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.registeredAt != "" && w.registeredAt == w.addr
}

func (w *WorkerClient) markRegistered(addr string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.registeredAt = addr
}

// switchMaster moves calls off the master at from: to hint if the master named
// a leader, otherwise to the next master in the list.
func (w *WorkerClient) switchMaster(from, hint string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.addr != from {
		return nil // a concurrent call already moved on
	}

	next := hint
	if next == "" || next == from {
		// A hint outside the list gives index -1, so this starts again at the first master.
		next = w.masterAddrs[(slices.Index(w.masterAddrs, from)+1)%len(w.masterAddrs)]
	}
	conn, err := grpc.NewClient(next, w.dialOpts...)
	if err != nil {
		return fmt.Errorf("failed to connect to master %s: %w", next, err)
	}
	if err := w.conn.Close(); err != nil {
		w.logger.Warn("Failed to close connection to previous master", zap.String("master", from), zap.Error(err))
	}
	w.conn = conn
	w.addr = next
	return nil
}
