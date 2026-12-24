// Package scheduler assigns pending jobs to workers, and takes jobs back from
// workers that go silent. Only the leading master's scheduler acts.
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/config"
	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/metrics"
	"github.com/francisco3ferraz/conductor/internal/rpc"
	"go.uber.org/zap"
	"google.golang.org/grpc/credentials"
)

type Scheduler struct {
	raftNode *consensus.RaftNode
	fsm      *consensus.FSM
	applier  *consensus.Applier
	logger   *zap.Logger
	cfg      *config.Config

	workerConns *rpc.ConnPool

	metrics *metrics.Metrics

	loads   map[string]workerLoad // by worker ID
	loadsMu sync.Mutex

	// readyTerm is the last Raft term takeLeadership finished in.
	readyTerm atomic.Uint64

	stopCh chan struct{}
}

// New uses workerCreds for the calls that push and cancel jobs on workers.
func New(raftNode *consensus.RaftNode, fsm *consensus.FSM, cfg *config.Config, workerCreds credentials.TransportCredentials, metrics *metrics.Metrics, logger *zap.Logger) *Scheduler {
	return &Scheduler{
		raftNode:    raftNode,
		fsm:         fsm,
		applier:     consensus.NewApplier(raftNode, cfg.Raft.ApplyTimeout),
		logger:      logger,
		cfg:         cfg,
		workerConns: rpc.NewConnPool(workerCreds),
		metrics:     metrics,
		loads:       make(map[string]workerLoad),
		stopCh:      make(chan struct{}),
	}
}

// Start runs the scheduling loop until ctx ends or Stop is called.
func (s *Scheduler) Start(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	go s.watchLeadership(ctx)
	go s.watchWorkers(ctx)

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
			if s.leading() {
				s.schedulePendingJobs(ctx)
				s.deleteOldJobs(time.Now())
			}
		}
	}
}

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

// leading reports whether this master is the leader and takeLeadership has
// finished in this term.
func (s *Scheduler) leading() bool {
	return s.raftNode.IsLeader() && s.raftNode.Term() == s.readyTerm.Load()
}

func (s *Scheduler) takeLeadership(ctx context.Context) {
	grpcAddr := net.JoinHostPort(s.cfg.Cluster.AdvertiseHost, strconv.Itoa(s.cfg.GRPC.MasterPort))

	for s.raftNode.IsLeader() {
		term := s.raftNode.Term()
		err := s.raftNode.Barrier(s.cfg.Raft.BarrierTimeout)
		if err == nil {
			s.loadsMu.Lock()
			clear(s.loads)
			s.loadsMu.Unlock()
			err = s.applier.SetLeader(s.raftNode.NodeID(), grpcAddr)
		}
		if err == nil {
			s.readyTerm.Store(term)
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

func (s *Scheduler) Stop() {
	s.logger.Info("Stopping scheduler")

	if err := s.workerConns.Close(); err != nil {
		s.logger.Error("Failed to close worker connections", zap.Error(err))
	}

	close(s.stopCh)
	s.logger.Info("Scheduler stopped")
}

func (s *Scheduler) deleteOldJobs(now time.Time) {
	endedBy := now.Add(-s.cfg.Scheduler.JobRetention)
	if !slices.ContainsFunc(s.fsm.ListJobs(), func(j *job.Job) bool { return j.EndedForGoodBy(endedBy) }) {
		return // or an idle cluster would write a log entry on every pass
	}
	if err := s.applier.DeleteOldJobs(endedBy); err != nil {
		s.logger.Error("Failed to delete old jobs", zap.Error(err))
	}
}

func (s *Scheduler) schedulePendingJobs(ctx context.Context) {
	jobs := s.fsm.ListJobs()

	var queue jobQueue
	for _, j := range jobs {
		if j.Status == job.StatusPending {
			queue.enqueue(j)
		}
	}

	if queue.size() == 0 {
		return
	}

	s.logger.Debug("Scheduling pending jobs", zap.Int("count", queue.size()))

	for queue.size() > 0 {
		j := queue.dequeue()

		start := time.Now()
		worker := s.leastLoadedWorker()
		if worker == nil {
			s.logger.Debug("No available workers")
			break
		}

		assigned, err := s.applier.AssignJob(j.ID, worker.ID)
		if err != nil {
			s.logger.Error("Failed to assign job in Raft",
				zap.String("job_id", j.ID),
				zap.String("worker_id", worker.ID),
				zap.Error(err),
			)
			s.metrics.SchedulingAttempts.WithLabelValues("raft_error").Inc()
			continue
		}

		if err := s.sendJobToWorker(ctx, assigned, worker); err != nil {
			s.logger.Error("Failed to send job to worker",
				zap.String("job_id", j.ID),
				zap.String("worker_id", worker.ID),
				zap.Error(err),
			)

			s.metrics.SchedulingAttempts.WithLabelValues("send_error").Inc()

			err := s.applier.UnassignJob(assigned.AttemptID())
			switch {
			case err == nil:
				s.logger.Info("Rolled back job assignment", zap.String("job_id", j.ID))
			case errors.Is(err, consensus.ErrRejected):
				s.logger.Info("Job moved on, assignment not rolled back", zap.String("job_id", j.ID), zap.Error(err))
			default:
				s.logger.Error("Failed to roll back job assignment", zap.String("job_id", j.ID), zap.Error(err))
			}
			continue
		}

		s.metrics.SchedulingAttempts.WithLabelValues("success").Inc()
		s.metrics.SchedulingLatency.Observe(time.Since(start).Seconds())

		// The worker's next heartbeat corrects this; until then later jobs in
		// this pass must see the slot as taken.
		s.loadsMu.Lock()
		load := s.loads[worker.ID]
		load.activeJobs++
		s.loads[worker.ID] = load
		s.loadsMu.Unlock()

		s.logger.Info("Job assigned to worker",
			zap.String("job_id", j.ID),
			zap.String("worker_id", worker.ID),
			zap.Int("priority", j.Priority),
		)

		if s.attemptEnded(assigned.AttemptID()) {
			if err := s.CancelJobOnWorker(ctx, assigned.AttemptID(), worker.ID, "ended before it was pushed"); err != nil {
				s.logger.Warn("Failed to stop job that ended before it was pushed", zap.String("job_id", j.ID), zap.Error(err))
			}
		}
	}
}

// attemptEnded reports whether an attempt is over: finished, cancelled or
// followed by a newer one.
func (s *Scheduler) attemptEnded(id job.AttemptID) bool {
	j, err := s.fsm.Job(id.JobID)
	if err != nil {
		return false
	}
	return j.Attempt > id.Attempt || j.Attempt == id.Attempt && j.Status != job.StatusAssigned
}

// lostAssignmentGrace is how long a job assigned to a worker may be missing
// from its heartbeats before its attempt fails.
func (s *Scheduler) lostAssignmentGrace() time.Duration {
	return s.cfg.Scheduler.AssignmentTimeout + 2*s.cfg.Worker.HeartbeatInterval
}

// reconcileAssignments fails the attempts that Raft gives to workerID but the
// worker does not hold.
func (s *Scheduler) reconcileAssignments(workerID string, heldAttempts []*proto.JobAttempt, now time.Time) {
	held := make(map[job.AttemptID]bool, len(heldAttempts))
	for _, a := range heldAttempts {
		held[job.AttemptID{JobID: a.JobId, Attempt: a.Attempt}] = true
	}

	s.loadsMu.Lock()
	prev := s.loads[workerID].missingSince
	s.loadsMu.Unlock()

	// Rebuilt on every heartbeat, so jobs that completed or arrived drop out.
	missing := make(map[job.AttemptID]time.Time)
	for _, j := range s.fsm.ListJobs() {
		id := j.AttemptID()
		if j.AssignedTo != workerID || j.Status != job.StatusAssigned || held[id] {
			continue
		}
		since, seen := prev[id]
		if !seen {
			since = now
		}
		if now.Sub(since) < s.lostAssignmentGrace() {
			missing[id] = since
			continue
		}
		err := s.applier.FailJob(id, workerID, fmt.Sprintf("worker %s does not hold the job", workerID))
		if errors.Is(err, consensus.ErrRejected) {
			s.logger.Info("Job moved on, attempt not failed", zap.String("job_id", j.ID), zap.Error(err))
			continue
		}
		if err != nil {
			s.logger.Error("Failed to fail lost attempt", zap.String("job_id", j.ID), zap.Error(err))
			missing[id] = since
			continue
		}
		s.logger.Warn("Failed attempt its worker does not hold",
			zap.String("job_id", j.ID),
			zap.String("worker_id", workerID),
			zap.Duration("missing_for", now.Sub(since)),
		)
	}

	s.loadsMu.Lock()
	load := s.loads[workerID]
	load.missingSince = missing
	s.loads[workerID] = load
	s.loadsMu.Unlock()
}

func (s *Scheduler) WorkerCount() int {
	return len(s.fsm.ListWorkers())
}

func (s *Scheduler) PendingJobCount() int {
	jobs := s.fsm.ListJobs()
	count := 0
	for _, j := range jobs {
		if j.Status == job.StatusPending {
			count++
		}
	}
	return count
}
