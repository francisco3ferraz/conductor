package scheduler

import (
	"context"
	"fmt"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/storage"
	"go.uber.org/zap"
)

const (
	// MinWorkerCapacity is the minimum allowed concurrent jobs per worker
	MinWorkerCapacity = 1
	// MaxWorkerCapacity is the maximum allowed concurrent jobs per worker
	MaxWorkerCapacity = 1000

	// silenceCheckInterval is how late past its timeout a silent worker may be removed.
	silenceCheckInterval = time.Second
)

// workerLoad is what the leader learns about a worker from its heartbeats.
// Which workers exist, and where, comes only from the replicated state.
type workerLoad struct {
	// lastHeartbeat starts as the time this leader began waiting for one.
	lastHeartbeat time.Time
	activeJobs    int
	// missingSince records when each attempt Raft assigns to the worker was
	// first missing from its heartbeat.
	missingSince map[job.AttemptID]time.Time
}

// RegisterWorker registers a new worker with validation
func (s *Scheduler) RegisterWorker(id, address string, maxJobs int) error {
	if maxJobs < MinWorkerCapacity {
		return fmt.Errorf("worker capacity %d is below minimum %d", maxJobs, MinWorkerCapacity)
	}
	if maxJobs > MaxWorkerCapacity {
		return fmt.Errorf("worker capacity %d exceeds maximum %d", maxJobs, MaxWorkerCapacity)
	}

	// Before the Raft write, so the worker is never listed with the heartbeat
	// time of an earlier registration.
	s.loadsMu.Lock()
	s.loads[id] = workerLoad{lastHeartbeat: time.Now()}
	s.loadsMu.Unlock()

	if err := s.applier.RegisterWorker(&storage.WorkerInfo{ID: id, Address: address, MaxConcurrentJobs: maxJobs}); err != nil {
		return err
	}

	s.logger.Info("Worker registered",
		zap.String("worker_id", id),
		zap.String("address", address),
		zap.Int("max_jobs", maxJobs),
	)
	return nil
}

// RecordWorkerHeartbeat records a registered worker's load and the state of
// its jobs. It returns the held attempts that are over. The worker can hold one
// when it was removed while paused, or when a cancel did not reach it.
func (s *Scheduler) RecordWorkerHeartbeat(workerID string, activeJobs int, held, running []*proto.JobAttempt) (ended []*proto.JobAttempt) {
	if !s.leading() {
		return nil // takeLeadership is about to discard all loads
	}
	now := time.Now()

	s.loadsMu.Lock()
	load := s.loads[workerID]
	load.lastHeartbeat = now
	load.activeJobs = activeJobs
	s.loads[workerID] = load
	s.loadsMu.Unlock()

	s.recordStarts(workerID, running, now)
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

// availableWorkers returns the registered workers with a free slot.
func (s *Scheduler) availableWorkers() []*Worker {
	workers := s.fsm.ListWorkers()

	s.loadsMu.Lock()
	defer s.loadsMu.Unlock()
	var available []*Worker
	for _, w := range workers {
		if active := s.loads[w.ID].activeJobs; active < w.MaxConcurrentJobs {
			available = append(available, &Worker{WorkerInfo: w, ActiveJobs: active})
		}
	}
	return available
}

// watchWorkers has its own goroutine because the scheduling loop can block for
// seconds pushing a job to the very worker that must be removed.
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

// silence returns how long a worker has been silent. A worker this leader has
// no heartbeat time for, such as one inherited from the previous leader, is
// counted from now, so it gets a full timeout.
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
