package scheduler

import (
	"context"
	"fmt"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/job"
	"go.uber.org/zap"
)

const (
	minWorkerCapacity = 1
	maxWorkerCapacity = 1000

	// silenceCheckInterval is how late past its timeout a silent worker may be removed.
	silenceCheckInterval = time.Second
)

// workerLoad is what the leader learns about a worker from its heartbeats.
type workerLoad struct {
	// lastHeartbeat starts as the time this leader began waiting for one.
	lastHeartbeat time.Time
	activeJobs    int
	// pushFailed is set until the next heartbeat. A worker that is down or
	// stopping can look like the least loaded one, and would be tried for every job.
	pushFailed bool
	// missingSince records when each attempt Raft assigns to the worker was
	// first missing from its heartbeat.
	missingSince map[job.AttemptID]time.Time
}

func (s *Scheduler) RegisterWorker(id, address string, maxJobs int) error {
	if maxJobs < minWorkerCapacity {
		return fmt.Errorf("worker capacity %d is below minimum %d", maxJobs, minWorkerCapacity)
	}
	if maxJobs > maxWorkerCapacity {
		return fmt.Errorf("worker capacity %d exceeds maximum %d", maxJobs, maxWorkerCapacity)
	}

	// Before the Raft write, so the worker is never listed with the heartbeat
	// time of an earlier registration.
	s.loadsMu.Lock()
	s.loads[id] = workerLoad{lastHeartbeat: time.Now()}
	s.loadsMu.Unlock()

	if err := s.applier.RegisterWorker(&consensus.WorkerInfo{ID: id, Address: address, MaxConcurrentJobs: maxJobs}); err != nil {
		return err
	}

	s.logger.Info("Worker registered",
		zap.String("worker_id", id),
		zap.String("address", address),
		zap.Int("max_jobs", maxJobs),
	)
	s.Wake()
	return nil
}

// addLoad keeps a worker's load current between its heartbeats, which correct it.
func (s *Scheduler) addLoad(workerID string, jobs int) {
	s.loadsMu.Lock()
	defer s.loadsMu.Unlock()
	load := s.loads[workerID]
	load.activeJobs = max(0, load.activeJobs+jobs) // a heartbeat may have counted the change already
	s.loads[workerID] = load
}

func (s *Scheduler) markPushFailed(workerID string) {
	s.loadsMu.Lock()
	defer s.loadsMu.Unlock()
	load := s.loads[workerID]
	load.pushFailed = true
	s.loads[workerID] = load
}

func (s *Scheduler) pushFailed(workerID string) bool {
	s.loadsMu.Lock()
	defer s.loadsMu.Unlock()
	return s.loads[workerID].pushFailed
}

// RecordWorkerHeartbeat returns the held attempts that are over.
func (s *Scheduler) RecordWorkerHeartbeat(workerID string, activeJobs int, held []*proto.JobAttempt) (ended []*proto.JobAttempt) {
	if !s.leading() {
		return nil // takeLeadership is about to discard all loads
	}
	now := time.Now()

	s.loadsMu.Lock()
	load := s.loads[workerID]
	load.lastHeartbeat = now
	load.activeJobs = activeJobs
	load.pushFailed = false
	s.loads[workerID] = load
	s.loadsMu.Unlock()

	s.reconcileAssignments(workerID, held, now)

	for _, a := range held {
		if s.attemptEnded(job.AttemptID{JobID: a.JobId, Attempt: a.Attempt}) {
			ended = append(ended, a)
		}
	}
	return ended
}

// WorkerLoad returns what a worker last reported. ok is false on a master that
// is not leading, because workers only report to the leader.
func (s *Scheduler) WorkerLoad(workerID string) (activeJobs int, lastHeartbeat time.Time, ok bool) {
	if !s.leading() {
		return 0, time.Time{}, false
	}
	s.loadsMu.Lock()
	defer s.loadsMu.Unlock()
	load, ok := s.loads[workerID]
	return load.activeJobs, load.lastHeartbeat, ok
}

// leastLoadedWorker returns nil if no worker can take a job.
func (s *Scheduler) leastLoadedWorker() *consensus.WorkerInfo {
	workers := s.fsm.ListWorkers()

	s.loadsMu.Lock()
	defer s.loadsMu.Unlock()
	var least *consensus.WorkerInfo
	for _, w := range workers {
		load := s.loads[w.ID]
		if !load.pushFailed && load.activeJobs < w.MaxConcurrentJobs && (least == nil || load.activeJobs < s.loads[least.ID].activeJobs) {
			least = w
		}
	}
	return least
}

func (s *Scheduler) watchWorkers(ctx context.Context) {
	ticker := time.NewTicker(silenceCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stopCh:
			return
		case now := <-ticker.C:
			s.removeSilentWorkers(now)
		}
	}
}

// removeSilentWorkers removes every worker not heard from for the heartbeat
// timeout, which also frees its jobs for the next scheduling pass.
func (s *Scheduler) removeSilentWorkers(now time.Time) {
	if !s.leading() {
		return
	}
	for _, w := range s.fsm.ListWorkers() {
		silence := s.silence(w.ID, now)
		if silence < s.cfg.Worker.HeartbeatTimeout {
			continue
		}
		if err := s.applier.RemoveWorker(w.ID); err != nil {
			s.logger.Error("Failed to remove silent worker", zap.String("worker_id", w.ID), zap.Error(err))
			continue
		}
		s.logger.Warn("Removed silent worker", zap.String("worker_id", w.ID), zap.Duration("silent_for", silence))

		s.loadsMu.Lock()
		delete(s.loads, w.ID)
		s.loadsMu.Unlock()
	}
}

// silence returns how long a worker has been silent, counted from now if this
// leader has no heartbeat time for it.
func (s *Scheduler) silence(workerID string, now time.Time) time.Duration {
	s.loadsMu.Lock()
	defer s.loadsMu.Unlock()
	load := s.loads[workerID]
	if load.lastHeartbeat.IsZero() {
		load.lastHeartbeat = now
		s.loads[workerID] = load
	}
	return now.Sub(load.lastHeartbeat)
}
