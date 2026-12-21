package scheduler

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/francisco3ferraz/conductor/internal/config"
	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/failover"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/metrics"
	"github.com/francisco3ferraz/conductor/internal/storage"
	"github.com/francisco3ferraz/conductor/internal/worker"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// Scheduler assigns jobs to workers
type Scheduler struct {
	raftNode *consensus.RaftNode
	fsm      *consensus.FSM
	applier  *consensus.ApplyCommand
	logger   *zap.Logger
	cfg      *config.Config

	registry *worker.Registry
	policy   SchedulingPolicy
	mu       sync.RWMutex

	// Failover components
	failureDetector *failover.FailureDetector
	recoveryManager *failover.RecoveryManager

	// Connection pooling for worker gRPC connections, dialled with workerCreds
	workerConns map[string]*grpc.ClientConn
	workerCreds credentials.TransportCredentials
	connMu      sync.RWMutex

	// Parent context for lifecycle management
	ctx context.Context

	// Metrics
	metrics *metrics.Metrics

	// missingSince records, per worker, when each job Raft assigns to that
	// worker was first missing from its heartbeat. Only the leader fills it.
	missingSince map[string]map[string]time.Time
	missingMu    sync.Mutex

	stopCh chan struct{}
}

// NewScheduler creates a new job scheduler. workerCreds secure the calls
// that push and cancel jobs on workers.
func NewScheduler(ctx context.Context, raftNode *consensus.RaftNode, fsm *consensus.FSM, cfg *config.Config, workerCreds credentials.TransportCredentials, metrics *metrics.Metrics, logger *zap.Logger) *Scheduler {
	s := &Scheduler{
		raftNode:     raftNode,
		fsm:          fsm,
		applier:      consensus.NewApplyCommand(raftNode, cfg.Raft.ApplyTimeout),
		logger:       logger,
		cfg:          cfg,
		registry:     worker.NewRegistry(),
		policy:       NewLeastLoadedPolicy(), // Default to least-loaded policy
		workerConns:  make(map[string]*grpc.ClientConn),
		workerCreds:  workerCreds,
		ctx:          ctx,
		metrics:      metrics,
		missingSince: make(map[string]map[string]time.Time),
		stopCh:       make(chan struct{}),
	}

	// Initialize failover components
	onWorkerFailure := func(workerID string) {
		s.handleWorkerFailure(workerID)
	}

	s.failureDetector = failover.NewFailureDetector(
		cfg.Worker.HeartbeatTimeout,
		2*time.Second, // Check interval
		onWorkerFailure,
		logger,
	)

	s.recoveryManager = failover.NewRecoveryManager(
		ctx,
		s,
		fsm,
		s.applier,
		5*time.Second, // Retry delay
		logger,
	)

	return s
}

// Start starts the scheduler background loop
func (s *Scheduler) Start(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	// Start failover components
	if s.failureDetector != nil {
		go s.failureDetector.Start(ctx)
	}
	if s.recoveryManager != nil {
		go s.recoveryManager.Start()
	}
	go s.watchLeadership(ctx)

	s.logger.Info("Scheduler started")

	for {
		select {
		case <-ctx.Done():
			s.logger.Info("Scheduler stopped")
			return
		case <-s.stopCh:
			s.logger.Info("Scheduler stopped")
			return
		case <-ticker.C:
			// Wrap scheduler operations in panic recovery to prevent loop from dying
			func() {
				defer func() {
					if r := recover(); r != nil {
						s.logger.Error("Panic in scheduler loop",
							zap.Any("panic", r),
							zap.Stack("stack"))
					}
				}()

				// Only schedule if we're the leader
				if s.raftNode.IsLeader() {
					s.schedulePendingJobs(ctx)
					s.checkJobTimeouts(ctx)
				}
			}()
		}
	}
}

// watchLeadership runs the setup this master needs each time it becomes leader.
func (s *Scheduler) watchLeadership(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case isLeader := <-s.raftNode.LeaderCh():
			if isLeader {
				s.takeLeadership(ctx)
			}
		}
	}
}

// takeLeadership prepares this master to lead: it catches up with the Raft
// log, takes over the replicated worker list, then announces its gRPC address
// so followers start forwarding to it. It retries until it succeeds or
// leadership is lost, because until then nothing can be scheduled.
func (s *Scheduler) takeLeadership(ctx context.Context) {
	host, _, err := net.SplitHostPort(s.cfg.Cluster.BindAddr)
	if err != nil {
		s.logger.Error("Cannot take leadership: invalid bind address", zap.String("bind_addr", s.cfg.Cluster.BindAddr), zap.Error(err))
		return
	}
	grpcAddr := net.JoinHostPort(host, strconv.Itoa(s.cfg.GRPC.MasterPort))

	for s.raftNode.IsLeader() {
		err := s.raftNode.Barrier(s.cfg.Raft.BarrierTimeout)
		if err == nil {
			s.loadWorkersFromRaft()
			err = s.applier.SetLeader(s.raftNode.NodeID(), grpcAddr)
		}
		if err == nil {
			s.logger.Info("Took leadership", zap.String("grpc_addr", grpcAddr))
			return
		}
		s.logger.Error("Failed to take leadership, retrying", zap.Error(err))
		select {
		case <-ctx.Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// loadWorkersFromRaft replaces this master's in-memory worker list with the
// replicated one. Each worker gets a fresh heartbeat time, so it has a full
// heartbeat timeout to reach the new leader before its jobs are retried.
func (s *Scheduler) loadWorkersFromRaft() {
	for _, w := range s.registry.List() {
		s.registry.Unregister(w.ID)
		s.failureDetector.UnregisterWorker(w.ID)
	}
	workers := s.fsm.ListWorkers()
	for _, w := range workers {
		s.registry.Register(w.ID, w.Address, w.MaxConcurrentJobs)
		s.failureDetector.RegisterWorker(w)
	}
	s.missingMu.Lock()
	s.missingSince = make(map[string]map[string]time.Time)
	s.missingMu.Unlock()
	s.logger.Info("Loaded workers from Raft", zap.Int("count", len(workers)))
}

// Stop stops the scheduler
func (s *Scheduler) Stop() {
	s.logger.Info("Stopping scheduler")

	// Stop failure detector
	if s.failureDetector != nil {
		s.failureDetector.Stop()
	}

	// Stop recovery manager
	if s.recoveryManager != nil {
		s.recoveryManager.Stop()
	}

	// Close all worker connections
	s.connMu.Lock()
	for addr, conn := range s.workerConns {
		if err := conn.Close(); err != nil {
			s.logger.Error("Failed to close worker connection",
				zap.String("addr", addr),
				zap.Error(err))
		}
	}
	s.workerConns = make(map[string]*grpc.ClientConn)
	s.connMu.Unlock()

	close(s.stopCh)
	s.logger.Info("Scheduler stopped")
}

// checkJobTimeouts checks for timed out jobs and fails them
func (s *Scheduler) checkJobTimeouts(ctx context.Context) {
	jobs := s.fsm.ListJobs()

	for _, j := range jobs {
		if j.IsTimeout() {
			s.logger.Warn("Job timed out",
				zap.String("job_id", j.ID),
				zap.String("worker_id", j.AssignedTo),
				zap.Duration("timeout", j.TimeoutDuration()),
				zap.Duration("elapsed", time.Since(j.StartedAt)),
			)

			// Cancel job on worker BEFORE failing in Raft
			if j.AssignedTo != "" {
				if err := s.cancelJobOnWorker(ctx, j.ID, j.AssignedTo, "timeout"); err != nil {
					s.logger.Error("Failed to cancel job on worker",
						zap.String("job_id", j.ID),
						zap.String("worker_id", j.AssignedTo),
						zap.Error(err),
					)
					// Continue anyway - worker might be dead
				} else {
					s.logger.Info("Successfully cancelled job on worker",
						zap.String("job_id", j.ID),
						zap.String("worker_id", j.AssignedTo),
					)
				}
			}

			// Then fail the job in Raft FSM
			timeoutErr := fmt.Sprintf("job timed out after %v", j.TimeoutDuration())
			if err := s.applier.FailJob(j.ID, j.AssignedTo, timeoutErr); err != nil {
				s.logger.Error("Failed to timeout job",
					zap.String("job_id", j.ID),
					zap.Error(err),
				)
			}
		}
	}
}

// schedulePendingJobs finds pending jobs and assigns them to workers
func (s *Scheduler) schedulePendingJobs(ctx context.Context) {
	// Get all jobs from FSM
	jobs := s.fsm.ListJobs()

	// Find pending jobs and add to priority queue
	queue := NewJobQueue()
	for _, j := range jobs {
		if j.Status == job.StatusPending {
			queue.Enqueue(j)
		}
	}

	if queue.IsEmpty() {
		return
	}

	s.logger.Debug("Scheduling pending jobs", zap.Int("count", queue.Size()))

	// Get available workers
	workers := s.registry.List()
	availableWorkers := make([]*worker.WorkerInfo, 0)
	for i := range workers {
		w := &workers[i] // Take address of copy
		if w.Status == "active" && w.ActiveJobs < w.MaxConcurrentJobs {
			availableWorkers = append(availableWorkers, w)
		}
	}

	if len(availableWorkers) == 0 {
		s.logger.Debug("No available workers")
		return
	}

	// Process jobs from priority queue using configured scheduling policy
	for !queue.IsEmpty() {
		j := queue.Dequeue()

		// Re-check available workers (capacity may have changed)
		availableWorkers = make([]*worker.WorkerInfo, 0)
		freshWorkers := s.registry.List()
		for i := range freshWorkers {
			w := &freshWorkers[i] // Take address of copy
			if w.Status == "active" && w.ActiveJobs < w.MaxConcurrentJobs {
				availableWorkers = append(availableWorkers, w)
			}
		}

		if len(availableWorkers) == 0 {
			s.logger.Debug("No more available workers")
			break
		}

		// Use configured policy to select best worker for this job
		// Acquire read lock to safely access policy field
		s.mu.RLock()
		policy := s.policy
		s.mu.RUnlock()

		start := time.Now()
		worker := policy.SelectWorker(j, availableWorkers)
		schedulingLatency := time.Since(start).Seconds()

		if worker == nil {
			s.logger.Warn("Policy returned no worker for job", zap.String("job_id", j.ID))
			if s.metrics != nil {
				policyName := "unknown"
				if policy != nil {
					policyName = policy.Name()
				}
				s.metrics.RecordSchedulingAttempt(policyName, "no_worker", schedulingLatency)
			}
			continue
		}

		// First mark as assigned in Raft so it won't be picked up again
		if err := s.applier.AssignJob(j.ID, worker.ID); err != nil {
			s.logger.Error("Failed to assign job in Raft",
				zap.String("job_id", j.ID),
				zap.String("worker_id", worker.ID),
				zap.Error(err),
			)
			if s.metrics != nil {
				policyName := "unknown"
				if policy != nil {
					policyName = policy.Name()
				}
				s.metrics.RecordSchedulingAttempt(policyName, "raft_error", schedulingLatency)
				s.metrics.AssignmentFailures.WithLabelValues("raft_error").Inc()
			}
			continue
		}

		// Now actually send the job to the worker via gRPC
		if err := s.sendJobToWorker(ctx, j, worker); err != nil {
			s.logger.Error("Failed to send job to worker, rolling back assignment",
				zap.String("job_id", j.ID),
				zap.String("worker_id", worker.ID),
				zap.Error(err),
			)

			if s.metrics != nil {
				policyName := "unknown"
				if policy != nil {
					policyName = policy.Name()
				}
				s.metrics.RecordSchedulingAttempt(policyName, "send_error", schedulingLatency)
				s.metrics.AssignmentFailures.WithLabelValues("send_error").Inc()
			}

			// CRITICAL: Rollback the Raft assignment to prevent orphaned jobs
			if rollbackErr := s.applier.UnassignJob(j.ID); rollbackErr != nil {
				s.logger.Error("Failed to rollback job assignment - job may be orphaned",
					zap.String("job_id", j.ID),
					zap.Error(rollbackErr),
				)
			} else {
				s.logger.Debug("Successfully rolled back job assignment",
					zap.String("job_id", j.ID),
				)
			}
			continue
		}

		// Record successful scheduling
		if s.metrics != nil {
			policyName := "unknown"
			if policy != nil {
				policyName = policy.Name()
			}
			s.metrics.RecordSchedulingAttempt(policyName, "success", schedulingLatency)
		}

		// Update worker's active job count in registry (not on the local copy!)
		if err := s.registry.IncrementActiveJobs(worker.ID); err != nil {
			s.logger.Warn("Failed to increment active jobs for worker",
				zap.String("worker_id", worker.ID),
				zap.Error(err))
		}

		s.logger.Info("Job assigned to worker",
			zap.String("job_id", j.ID),
			zap.String("worker_id", worker.ID),
			zap.Int("priority", j.Priority),
		)
	}
}

const (
	// MinWorkerCapacity is the minimum allowed concurrent jobs per worker
	MinWorkerCapacity = 1
	// MaxWorkerCapacity is the maximum allowed concurrent jobs per worker
	MaxWorkerCapacity = 1000
)

// RegisterWorker registers a new worker with validation
func (s *Scheduler) RegisterWorker(id, address string, maxJobs int) error {
	// Validate worker capacity
	if maxJobs < MinWorkerCapacity {
		s.logger.Error("Worker capacity too low",
			zap.String("worker_id", id),
			zap.Int("max_jobs", maxJobs),
			zap.Int("minimum", MinWorkerCapacity),
		)
		return fmt.Errorf("worker capacity %d is below minimum %d", maxJobs, MinWorkerCapacity)
	}

	if maxJobs > MaxWorkerCapacity {
		s.logger.Error("Worker capacity too high",
			zap.String("worker_id", id),
			zap.Int("max_jobs", maxJobs),
			zap.Int("maximum", MaxWorkerCapacity),
		)
		return fmt.Errorf("worker capacity %d exceeds maximum %d", maxJobs, MaxWorkerCapacity)
	}

	// Register in local registry
	s.registry.Register(id, address, maxJobs)

	// Also register in Raft FSM
	workerInfo := &storage.WorkerInfo{
		ID:                id,
		Address:           address,
		MaxConcurrentJobs: maxJobs,
		Status:            "active",
	}
	if err := s.applier.RegisterWorker(workerInfo); err != nil {
		s.logger.Error("Failed to register worker in FSM", zap.Error(err))
		return err
	}

	s.logger.Info("Worker registered",
		zap.String("worker_id", id),
		zap.String("address", address),
		zap.Int("max_jobs", maxJobs),
	)

	return nil
}

// CancelJobOnWorker cancels a running job on a worker (exposed for master server)
func (s *Scheduler) CancelJobOnWorker(ctx context.Context, jobID, workerID, reason string) error {
	return s.cancelJobOnWorker(ctx, jobID, workerID, reason)
}

// UpdateHeartbeat updates worker's last heartbeat time
func (s *Scheduler) UpdateHeartbeat(workerID string, activeJobs int) {
	s.registry.UpdateHeartbeat(workerID, activeJobs)
}

// RemoveWorker removes a worker
func (s *Scheduler) RemoveWorker(workerID string) {
	s.registry.Unregister(workerID)

	// Remove from Raft FSM
	if err := s.applier.RemoveWorker(workerID); err != nil {
		s.logger.Error("Failed to remove worker from FSM", zap.Error(err))
	}

	s.logger.Info("Worker removed", zap.String("worker_id", workerID))
}

// ListWorkers returns all registered workers
// Returns copies to prevent external mutations
func (s *Scheduler) ListWorkers() []worker.WorkerInfo {
	return s.registry.List()
}

// CheckWorkerHealth checks for inactive workers and marks them
func (s *Scheduler) CheckWorkerHealth(timeout time.Duration) {
	inactive := s.registry.MarkInactive(timeout)
	for _, workerID := range inactive {
		s.logger.Warn("Worker marked inactive",
			zap.String("worker_id", workerID),
		)
	}
}

// SetSchedulingPolicy sets the scheduling policy for job assignment
func (s *Scheduler) SetSchedulingPolicy(policy SchedulingPolicy) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.policy = policy
	s.logger.Info("Scheduling policy updated", zap.String("policy", policy.Name()))
}

// TriggerAssignment triggers the job assignment process
func (s *Scheduler) TriggerAssignment(ctx context.Context) error {
	// This method is called by the recovery manager to reassign jobs
	// We'll trigger the assignment loop manually
	go s.schedulePendingJobs(ctx)
	return nil
}

// handleWorkerFailure handles worker failure detected by failure detector
func (s *Scheduler) handleWorkerFailure(workerID string) {
	// A master that lost leadership keeps its old worker list until it leads
	// again; only the leader may act on a failure.
	if !s.raftNode.IsLeader() {
		return
	}
	s.logger.Warn("Worker failure detected by scheduler",
		zap.String("worker_id", workerID),
	)

	// Remove from registry
	s.RemoveWorker(workerID)

	// Trigger recovery if recovery manager is available
	if s.recoveryManager != nil {
		s.recoveryManager.HandleWorkerFailure(workerID)
	}
}

// RecordWorkerHeartbeat records a heartbeat from a worker
func (s *Scheduler) RecordWorkerHeartbeat(workerID string, stats *failover.WorkerStats, heldJobIDs, runningJobIDs []string) {
	if s.failureDetector != nil {
		s.failureDetector.RecordHeartbeat(workerID, stats)
	}

	// Also update the local registry
	s.registry.UpdateHeartbeat(workerID, int(stats.ActiveJobs))

	now := time.Now()
	s.recordStarts(workerID, runningJobIDs, now)
	s.reconcileAssignments(workerID, heldJobIDs, now)
}

// recordStarts moves the jobs a worker reports running from assigned to
// running in Raft, which starts their timeout. The start time is when the
// leader heard about it, up to one heartbeat after the worker began.
func (s *Scheduler) recordStarts(workerID string, runningJobIDs []string, now time.Time) {
	for _, id := range runningJobIDs {
		j, err := s.fsm.GetJob(id)
		if err != nil || j.AssignedTo != workerID || j.Status != job.StatusAssigned {
			continue // already recorded, or no longer this worker's attempt
		}
		if err := s.applier.StartJob(id, workerID, now); err != nil {
			s.logger.Error("Failed to record job start", zap.String("job_id", id), zap.Error(err))
		}
	}
}

// lostAssignmentGrace is how long a job assigned to a worker may be missing
// from its heartbeats before it is re-queued. It covers a push still in
// flight (up to the assignment timeout) and a heartbeat built just before the
// push arrived (the next heartbeat lists it).
func (s *Scheduler) lostAssignmentGrace() time.Duration {
	return s.cfg.Scheduler.AssignmentTimeout + 2*s.cfg.Worker.HeartbeatInterval
}

// reconcileAssignments re-queues jobs that Raft gives to workerID but the
// worker does not hold. An assigned job was never received (a leader recorded
// the assignment and died before pushing it), so it is re-queued without
// spending an attempt. A running job was lost by the worker, for example in a
// restart, so the attempt counts as failed.
func (s *Scheduler) reconcileAssignments(workerID string, heldJobIDs []string, now time.Time) {
	held := make(map[string]bool, len(heldJobIDs))
	for _, id := range heldJobIDs {
		held[id] = true
	}

	s.missingMu.Lock()
	defer s.missingMu.Unlock()

	// Rebuilt on every heartbeat, so jobs that completed or arrived drop out.
	prev := s.missingSince[workerID]
	missing := make(map[string]time.Time)
	for _, j := range s.fsm.ListJobs() {
		active := j.Status == job.StatusAssigned || j.Status == job.StatusRunning
		if j.AssignedTo != workerID || !active || held[j.ID] {
			continue
		}
		since, seen := prev[j.ID]
		if !seen {
			since = now
		}
		if now.Sub(since) < s.lostAssignmentGrace() {
			missing[j.ID] = since
			continue
		}
		var err error
		if j.Status == job.StatusAssigned {
			err = s.applier.UnassignJob(j.ID)
		} else {
			err = s.applier.FailJob(j.ID, workerID, fmt.Sprintf("worker %s no longer holds the job", workerID))
		}
		if err != nil {
			s.logger.Error("Failed to re-queue lost job", zap.String("job_id", j.ID), zap.Error(err))
			missing[j.ID] = since
			continue
		}
		s.logger.Warn("Re-queued job its worker does not hold",
			zap.String("job_id", j.ID),
			zap.String("worker_id", workerID),
			zap.String("was", j.Status.String()),
			zap.Duration("missing_for", now.Sub(since)),
		)
	}
	s.missingSince[workerID] = missing
}

// GetFailureDetector returns the failure detector (for master server integration)
func (s *Scheduler) GetFailureDetector() *failover.FailureDetector {
	return s.failureDetector
}

// GetRecoveryManager returns the recovery manager (for health checks)
func (s *Scheduler) GetRecoveryManager() *failover.RecoveryManager {
	return s.recoveryManager
}

// GetWorkerCount returns the number of active workers
func (s *Scheduler) GetWorkerCount() int {
	return s.registry.CountActive()
}

// GetAvailableWorkerCount returns the number of workers with available capacity
func (s *Scheduler) GetAvailableWorkerCount() int {
	return s.registry.CountAvailable()
}

// GetPendingJobCount returns the number of pending jobs
func (s *Scheduler) GetPendingJobCount() int {
	jobs := s.fsm.ListJobs()
	count := 0
	for _, j := range jobs {
		if j.Status == job.StatusPending {
			count++
		}
	}
	return count
}

// getWorkerConnection gets or creates a pooled gRPC connection to a worker
func (s *Scheduler) getWorkerConnection(addr string) (*grpc.ClientConn, error) {
	s.connMu.RLock()
	conn, exists := s.workerConns[addr]
	s.connMu.RUnlock()

	// Check if we have an existing healthy connection
	if exists {
		state := conn.GetState()
		if state.String() == "READY" || state.String() == "IDLE" {
			return conn, nil
		}
		// Connection is unhealthy, remove it
		s.connMu.Lock()
		delete(s.workerConns, addr)
		s.connMu.Unlock()
		conn.Close()
	}

	// Create new connection
	newConn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(s.workerCreds))
	if err != nil {
		return nil, fmt.Errorf("failed to connect to worker at %s: %w", addr, err)
	}

	// Store in pool
	s.connMu.Lock()
	s.workerConns[addr] = newConn
	s.connMu.Unlock()

	s.logger.Debug("Created new worker connection", zap.String("addr", addr))
	return newConn, nil
}
