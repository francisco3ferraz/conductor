// Package scheduler assigns pending jobs to workers, and takes jobs back from
// workers that go silent. Only the leading master's scheduler acts.
package scheduler

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/url"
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
	"github.com/francisco3ferraz/conductor/internal/security"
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
	auth        *security.AuthManager

	metrics *metrics.Metrics

	loads   map[string]workerLoad // by worker ID
	loadsMu sync.Mutex

	// readyTerm is the last Raft term takeLeadership finished in.
	readyTerm atomic.Uint64

	wake   chan struct{} // holds one request for a scheduling pass
	stopCh chan struct{}
}

// New uses workerCreds and auth for the calls that push and cancel jobs on workers.
func New(raftNode *consensus.RaftNode, fsm *consensus.FSM, cfg *config.Config, workerCreds credentials.TransportCredentials, auth *security.AuthManager, metrics *metrics.Metrics, logger *zap.Logger) *Scheduler {
	return &Scheduler{
		raftNode:    raftNode,
		fsm:         fsm,
		applier:     consensus.NewApplier(raftNode, cfg.Raft.ApplyTimeout),
		logger:      logger,
		cfg:         cfg,
		workerConns: rpc.NewConnPool(workerCreds),
		auth:        auth,
		metrics:     metrics,
		loads:       make(map[string]workerLoad),
		wake:        make(chan struct{}, 1),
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
	s.run(ctx, ticker.C)
}

// run makes a scheduling pass on every tick, for the retries that have become
// due, and on every Wake.
func (s *Scheduler) run(ctx context.Context, ticks <-chan time.Time) {
	for {
		select {
		case <-ctx.Done():
			s.logger.Info("Scheduler stopped")
			return
		case <-s.stopCh:
			s.logger.Info("Scheduler stopped")
			return
		case <-s.wake:
			if s.leading() {
				s.schedulePendingJobs(ctx)
			}
		case <-ticks:
			if s.leading() {
				s.schedulePendingJobs(ctx)
				s.deleteOldJobs(time.Now())
			}
		}
	}
}

// Wake asks for a scheduling pass now, or right after the current one.
func (s *Scheduler) Wake() {
	select {
	case s.wake <- struct{}{}:
	default: // a pass is already due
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

// dueJobs returns the jobs that can be assigned at now: highest priority first,
// then due longest. It reorders jobs.
func dueJobs(jobs []*job.Job, now time.Time) []*job.Job {
	due := slices.DeleteFunc(jobs, func(j *job.Job) bool {
		return j.Status != job.StatusPending || j.DueAt.After(now)
	})
	slices.SortFunc(due, func(a, b *job.Job) int {
		return cmp.Or(cmp.Compare(b.Priority, a.Priority), a.DueAt.Compare(b.DueAt))
	})
	return due
}

func (s *Scheduler) schedulePendingJobs(ctx context.Context) {
	due := dueJobs(s.fsm.ListJobs(), time.Now())
	if len(due) == 0 {
		return
	}

	s.logger.Debug("Scheduling due jobs", zap.Int("count", len(due)))

	for len(due) > 0 {
		n := min(len(due), maxGroup)
		var g group
		for _, j := range due[:n] {
			if !s.assignJob(j, &g) {
				n = len(due) // no worker is left for the others either
				break
			}
		}
		g.writes.Wait()

		var again []*job.Job
		for _, a := range g.assignments {
			if !s.pushJob(ctx, a) {
				again = append(again, a.job)
			}
		}
		due = slices.Concat(again, due[n:])
	}
}

// maxGroup limits how many jobs lose an attempt if the leader dies between
// assigning a group and pushing it.
const maxGroup = 16

// group is jobs assigned at the same time, because Raft stores what it gets
// together in one disk write.
type group struct {
	assignments []*assignment
	writes      sync.WaitGroup // done once every assignment has its job or err
}

type assignment struct {
	job    *job.Job
	worker *consensus.WorkerInfo
	start  time.Time
	err    error // from Raft
}

// assignJob picks a worker for a job and starts to record that in Raft. It
// returns false if no worker can take a job.
func (s *Scheduler) assignJob(j *job.Job, g *group) bool {
	defer s.setAsideOnPanic(j.ID)

	start := time.Now()
	worker := s.leastLoadedWorker()
	if worker == nil {
		s.logger.Debug("No available workers")
		return false
	}
	s.addLoad(worker.ID, 1) // now, so that the next job of the group sees it

	a := &assignment{job: j, worker: worker, start: start}
	g.assignments = append(g.assignments, a)
	g.writes.Go(func() {
		defer s.setAsideOnPanic(j.ID)
		assigned, err := s.applier.AssignJob(j.ID, worker.ID)
		if err != nil {
			a.err = err
			return
		}
		a.job = assigned
	})
	return true
}

// pushJob sends an assigned job to its worker. It returns false if it took the
// job back unsent, because the worker failed an earlier push.
func (s *Scheduler) pushJob(ctx context.Context, a *assignment) bool {
	j, worker := a.job, a.worker
	defer s.setAsideOnPanic(j.ID)

	if a.err != nil {
		s.addLoad(worker.ID, -1)
		s.logger.Error("Failed to assign job in Raft",
			zap.String("job_id", j.ID),
			zap.String("worker_id", worker.ID),
			zap.Error(a.err),
		)
		s.metrics.SchedulingAttempts.WithLabelValues("raft_error").Inc()
		return true
	}

	if s.pushFailed(worker.ID) {
		s.addLoad(worker.ID, -1)
		return !s.takeBack(j)
	}

	if err := s.sendJobToWorker(ctx, j, worker); err != nil {
		s.addLoad(worker.ID, -1)
		s.markPushFailed(worker.ID)
		s.logger.Error("Failed to send job to worker",
			zap.String("job_id", j.ID),
			zap.String("worker_id", worker.ID),
			zap.Error(err),
		)

		s.metrics.SchedulingAttempts.WithLabelValues("send_error").Inc()

		if s.takeBack(j) {
			s.Wake() // another worker may take it
		}
		return true
	}

	s.metrics.SchedulingAttempts.WithLabelValues("success").Inc()
	s.metrics.SchedulingLatency.Observe(time.Since(a.start).Seconds())

	s.logger.Info("Job assigned to worker",
		zap.String("job_id", j.ID),
		zap.String("worker_id", worker.ID),
		zap.Int("priority", j.Priority),
	)

	if s.attemptEnded(j.AttemptID()) {
		if err := s.CancelJobOnWorker(ctx, j.AttemptID(), worker.ID, "ended before it was pushed"); err != nil {
			s.logger.Warn("Failed to stop job that ended before it was pushed", zap.String("job_id", j.ID), zap.Error(err))
		}
	}
	return true
}

// takeBack makes an assigned job pending again. It returns false if it could not.
func (s *Scheduler) takeBack(j *job.Job) bool {
	err := s.applier.UnassignJob(j.AttemptID())
	switch {
	case err == nil:
		s.logger.Info("Rolled back job assignment", zap.String("job_id", j.ID))
	case errors.Is(err, consensus.ErrRejected):
		s.logger.Info("Job moved on, assignment not rolled back", zap.String("job_id", j.ID), zap.Error(err))
	default:
		s.logger.Error("Failed to roll back job assignment", zap.String("job_id", j.ID), zap.Error(err))
	}
	return err == nil
}

// setAsideOnPanic is deferred while a job is handled. It dead-letters a job that
// causes a panic, or the next leader would panic on it too, and panics again.
// The panic may have left loadsMu locked, so nothing here may take it.
func (s *Scheduler) setAsideOnPanic(jobID string) {
	p := recover()
	if p == nil {
		return
	}
	if err := s.applier.SetAsideJob(jobID, fmt.Sprintf("the scheduler panicked: %v", p)); err != nil {
		s.logger.Error("Failed to set aside the job that caused a panic", zap.String("job_id", jobID), zap.Error(err))
	}
	panic(p)
}

// RecordResult ends an attempt with the result its worker reports, which frees
// a slot on that worker.
func (s *Scheduler) RecordResult(id job.AttemptID, workerID string, result *job.Result) error {
	var err error
	if result.Success {
		err = s.applier.CompleteJob(id, workerID, result)
	} else {
		err = s.failJob(id, workerID, result.Error)
	}
	if err != nil {
		return err
	}
	s.addLoad(workerID, -1)
	s.Wake()
	return nil
}

// failJob fails an attempt and makes its job wait before the next one.
func (s *Scheduler) failJob(id job.AttemptID, workerID, errMsg string) error {
	if !s.leading() {
		return errors.New("this master is not ready to lead") // it may not know every failed attempt yet
	}
	j, err := s.fsm.Job(id.JobID)
	if err != nil {
		return fmt.Errorf("job %s: %w", id.JobID, err)
	}
	wait := retryWait(j.FailedAttempts+1, s.cfg.Scheduler.FirstRetryWait, s.cfg.Scheduler.MaxRetryWait)
	spread := rand.N(wait/5 + 1) // or jobs that failed together would all come back together
	return s.applier.FailJob(id, workerID, errMsg, wait+spread)
}

// retryWait returns how long a job waits at least after its nth failed attempt.
func retryWait(n int, first, longest time.Duration) time.Duration {
	wait := first
	for i := 1; i < n && wait < longest; i++ {
		wait *= 2
	}
	return min(wait, longest)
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
		err := s.failJob(id, workerID, fmt.Sprintf("worker %s does not hold the job", workerID))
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

// PendingJobCount returns how many jobs are pending in all, and how many of them
// are for host.
func (s *Scheduler) PendingJobCount(host string) (all, toHost int) {
	for _, j := range s.fsm.ListJobs() {
		if j.Status != job.StatusPending {
			continue
		}
		all++
		if u, err := url.Parse(j.URL); err == nil && u.Host == host {
			toHost++
		}
	}
	return all, toHost
}
