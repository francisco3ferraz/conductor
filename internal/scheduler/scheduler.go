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
	applier  *consensus.ApplyCommand
	logger   *zap.Logger
	cfg      *config.Config

	policy SchedulingPolicy
	mu     sync.RWMutex

	workerConns *rpc.ConnPool

	metrics *metrics.Metrics

	loads   map[string]workerLoad // by worker ID
	loadsMu sync.Mutex

	// readyTerm is the last Raft term takeLeadership finished in.
	readyTerm atomic.Uint64

	stopCh chan struct{}
}

// NewScheduler uses workerCreds for the calls that push and cancel jobs on workers.
func NewScheduler(raftNode *consensus.RaftNode, fsm *consensus.FSM, cfg *config.Config, workerCreds credentials.TransportCredentials, metrics *metrics.Metrics, logger *zap.Logger) *Scheduler {
	return &Scheduler{
		raftNode:    raftNode,
		fsm:         fsm,
		applier:     consensus.NewApplyCommand(raftNode, cfg.Raft.ApplyTimeout),
		logger:      logger,
		cfg:         cfg,
		policy:      NewLeastLoadedPolicy(),
		workerConns: rpc.NewConnPool(workerCreds),
		metrics:     metrics,
		loads:       make(map[string]workerLoad),
		stopCh:      make(chan struct{}),
	}
}

// Start runs the scheduling loop until ctx ends or Stop is called. Only this
// loop assigns jobs, so two scheduling passes never run at once.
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
			// One bad pass must not end scheduling on this master for good.
			func() {
				defer func() {
					if r := recover(); r != nil {
						s.logger.Error("Panic in scheduler loop",
							zap.Any("panic", r),
							zap.Stack("stack"))
					}
				}()

				if s.leading() {
					s.schedulePendingJobs(ctx)
					s.checkJobTimeouts(ctx)
					s.deleteOldJobs(time.Now())
				}
			}()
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
// finished in this term. Checking the term covers a master that loses and wins
// back leadership: it must not remove workers by the heartbeats of its old term.
func (s *Scheduler) leading() bool {
	return s.raftNode.IsLeader() && s.raftNode.Term() == s.readyTerm.Load()
}

// takeLeadership prepares this master to lead: it catches up with the Raft
// log, gives every worker a full heartbeat timeout to reach it, then announces
// its gRPC address so followers start forwarding to it. It retries until it
// succeeds or leadership is lost, because until then nothing can be scheduled.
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

			// Recorded before the worker is told: once told, the worker reports
			// "context canceled", which would be recorded instead of the timeout.
			timeoutErr := fmt.Sprintf("job timed out after %v", j.TimeoutDuration())
			if err := s.applier.FailJob(j.AttemptID(), j.AssignedTo, timeoutErr); err != nil {
				s.logger.Error("Failed to timeout job",
					zap.String("job_id", j.ID),
					zap.Error(err),
				)
				continue
			}
			if err := s.cancelJobOnWorker(ctx, j.AttemptID(), j.AssignedTo, "timeout"); err != nil {
				s.logger.Error("Failed to cancel job on worker",
					zap.String("job_id", j.ID),
					zap.String("worker_id", j.AssignedTo),
					zap.Error(err),
				)
			}
		}
	}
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

	for !queue.IsEmpty() {
		j := queue.Dequeue()

		s.mu.RLock()
		policy := s.policy
		s.mu.RUnlock()

		start := time.Now()
		// Read again for each job: the last one took a slot, and a push can
		// block long enough for its worker to be removed.
		worker := policy.SelectWorker(j, s.availableWorkers())
		if worker == nil {
			s.logger.Debug("No available workers")
			break
		}

		// Recorded before the push, so a new leader knows who may be running the job.
		assigned, err := s.applier.AssignJob(j.ID, worker.ID)
		if err != nil {
			s.logger.Error("Failed to assign job in Raft",
				zap.String("job_id", j.ID),
				zap.String("worker_id", worker.ID),
				zap.Error(err),
			)
			s.metrics.SchedulingAttempts.WithLabelValues(policy.Name(), "raft_error").Inc()
			s.metrics.AssignmentFailures.WithLabelValues("raft_error").Inc()
			continue
		}

		if err := s.sendJobToWorker(ctx, assigned, worker.WorkerInfo); err != nil {
			s.logger.Error("Failed to send job to worker",
				zap.String("job_id", j.ID),
				zap.String("worker_id", worker.ID),
				zap.Error(err),
			)

			s.metrics.SchedulingAttempts.WithLabelValues(policy.Name(), "send_error").Inc()
			s.metrics.AssignmentFailures.WithLabelValues("send_error").Inc()

			err := s.applier.UnassignJob(assigned.AttemptID())
			switch {
			case err == nil:
				s.logger.Info("Rolled back job assignment", zap.String("job_id", j.ID))
			case errors.Is(err, consensus.ErrRejected):
				// The push can time out here and still reach the worker, which
				// may have started the job by now. That attempt must go on.
				s.logger.Info("Job moved on, assignment not rolled back", zap.String("job_id", j.ID), zap.Error(err))
			default:
				s.logger.Error("Failed to roll back job assignment", zap.String("job_id", j.ID), zap.Error(err))
			}
			continue
		}

		s.metrics.SchedulingAttempts.WithLabelValues(policy.Name(), "success").Inc()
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

		// A cancel that reached the worker before the push found nothing to stop.
		if s.attemptEnded(assigned.AttemptID()) {
			if err := s.cancelJobOnWorker(ctx, assigned.AttemptID(), worker.ID, "ended before it was pushed"); err != nil {
				s.logger.Warn("Failed to stop job that ended before it was pushed", zap.String("job_id", j.ID), zap.Error(err))
			}
		}
	}
}

// attemptEnded reports whether an attempt is over: finished, cancelled or
// followed by a newer one. An attempt newer than this master knows of is not
// over: a deposed leader hears of attempts its successor made.
func (s *Scheduler) attemptEnded(id job.AttemptID) bool {
	j, err := s.fsm.GetJob(id.JobID)
	if err != nil {
		// Deleted, or assigned by a newer leader this master has not heard from.
		// Stopping the second would lose work; running the first only wastes some,
		// because its result is refused.
		return false
	}
	active := j.Status == job.StatusAssigned || j.Status == job.StatusRunning
	return j.Attempt > id.Attempt || j.Attempt == id.Attempt && !active
}

func (s *Scheduler) CancelJobOnWorker(ctx context.Context, id job.AttemptID, workerID, reason string) error {
	return s.cancelJobOnWorker(ctx, id, workerID, reason)
}

func (s *Scheduler) SetSchedulingPolicy(policy SchedulingPolicy) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.policy = policy
	s.logger.Info("Scheduling policy updated", zap.String("policy", policy.Name()))
}

// recordStarts moves the jobs a worker reports running from assigned to
// running in Raft, which starts their timeout. The start time is when the
// leader heard about it, up to one heartbeat after the worker began.
func (s *Scheduler) recordStarts(workerID string, running []*proto.JobAttempt, now time.Time) {
	for _, a := range running {
		id := job.AttemptID{JobID: a.JobId, Attempt: a.Attempt}
		j, err := s.fsm.GetJob(id.JobID)
		if err != nil || j.AttemptID() != id || j.AssignedTo != workerID || j.Status != job.StatusAssigned {
			continue // already recorded, or no longer this worker's attempt
		}
		if err := s.applier.StartJob(id, workerID, now); err != nil {
			s.logger.Error("Failed to record job start", zap.String("job_id", id.JobID), zap.Error(err))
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
// counting a failure. A running job was lost by the worker, for example in a
// restart, so the attempt counts as failed.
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
		active := j.Status == job.StatusAssigned || j.Status == job.StatusRunning
		if j.AssignedTo != workerID || !active || held[id] {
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
		var err error
		if j.Status == job.StatusAssigned {
			err = s.applier.UnassignJob(id)
		} else {
			err = s.applier.FailJob(id, workerID, fmt.Sprintf("worker %s no longer holds the job", workerID))
		}
		if errors.Is(err, consensus.ErrRejected) {
			s.logger.Info("Job moved on, not re-queued", zap.String("job_id", j.ID), zap.Error(err))
			continue
		}
		if err != nil {
			s.logger.Error("Failed to re-queue lost job", zap.String("job_id", j.ID), zap.Error(err))
			missing[id] = since
			continue
		}
		s.logger.Warn("Re-queued job its worker does not hold",
			zap.String("job_id", j.ID),
			zap.String("worker_id", workerID),
			zap.String("was", j.Status.String()),
			zap.Duration("missing_for", now.Sub(since)),
		)
	}

	s.loadsMu.Lock()
	load := s.loads[workerID]
	load.missingSince = missing
	s.loads[workerID] = load
	s.loadsMu.Unlock()
}

func (s *Scheduler) GetWorkerCount() int {
	return len(s.fsm.ListWorkers())
}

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
