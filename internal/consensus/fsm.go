// Package consensus replicates the cluster's jobs and workers through Raft.
package consensus

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/metrics"
	"github.com/hashicorp/raft"
	"go.uber.org/zap"
)

var ErrNotFound = errors.New("not found")

// WorkerInfo is a registered worker. It is never changed in place: a worker
// that registers again gets a new one.
type WorkerInfo struct {
	ID                string
	Address           string
	MaxConcurrentJobs int
}

// FSM is the state every master replicates by applying the same Raft log.
type FSM struct {
	mu              sync.RWMutex
	jobs            map[string]*job.Job
	unfinished      map[string]*job.Job // the same *job.Job as in jobs; apart, because finished jobs soon outnumber them
	workers         map[string]*WorkerInfo
	deadLetterQueue map[string]*job.Job // the same *job.Job as in jobs
	logger          *zap.Logger
	metrics         *metrics.Metrics
	leader          setLeaderPayload
}

const (
	commandSubmitJob      = "submit_job"
	commandAssignJob      = "assign_job"
	commandUnassignJob    = "unassign_job"
	commandCompleteJob    = "complete_job"
	commandFailJob        = "fail_job"
	commandSetAsideJob    = "set_aside_job"
	commandCancelJob      = "cancel_job"
	commandRetryFromDLQ   = "retry_from_dlq"
	commandDeleteOldJobs  = "delete_old_jobs"
	commandRegisterWorker = "register_worker"
	commandRemoveWorker   = "remove_worker"
	commandSetLeader      = "set_leader"
)

// command is one Raft log entry. An Attempt in a payload, and the WorkerID
// beside it, must match the job's current ones.
type command struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

type submitJobPayload struct {
	Job *job.Job `json:"job"`
}

type assignJobPayload struct {
	JobID    string `json:"job_id"`
	WorkerID string `json:"worker_id"`
}

type unassignJobPayload struct {
	JobID   string `json:"job_id"`
	Attempt int64  `json:"attempt"`
}

type completeJobPayload struct {
	JobID    string      `json:"job_id"`
	Attempt  int64       `json:"attempt"`
	WorkerID string      `json:"worker_id"`
	Result   *job.Result `json:"result"`
	At       time.Time   `json:"at"`
}

type failJobPayload struct {
	JobID    string    `json:"job_id"`
	Attempt  int64     `json:"attempt"`
	WorkerID string    `json:"worker_id"`
	Error    string    `json:"error"`
	At       time.Time `json:"at"`
	DueAt    time.Time `json:"due_at"`
}

type setAsideJobPayload struct {
	JobID string    `json:"job_id"`
	Error string    `json:"error"`
	At    time.Time `json:"at"`
}

type cancelJobPayload struct {
	JobID string    `json:"job_id"`
	At    time.Time `json:"at"`
}

type retryFromDLQPayload struct {
	JobID string    `json:"job_id"`
	At    time.Time `json:"at"`
}

type deleteOldJobsPayload struct {
	EndedBy time.Time `json:"ended_by"`
}

type registerWorkerPayload struct {
	Worker *WorkerInfo `json:"worker"`
}

type removeWorkerPayload struct {
	WorkerID string    `json:"worker_id"`
	At       time.Time `json:"at"`
}

type setLeaderPayload struct {
	NodeID   string `json:"node_id"`
	GRPCAddr string `json:"grpc_addr"`
}

func NewFSM(metrics *metrics.Metrics, logger *zap.Logger) *FSM {
	return &FSM{
		jobs:            make(map[string]*job.Job),
		unfinished:      make(map[string]*job.Job),
		workers:         make(map[string]*WorkerInfo),
		deadLetterQueue: make(map[string]*job.Job),
		logger:          logger,
		metrics:         metrics,
	}
}

func (f *FSM) Apply(log *raft.Log) any {
	var cmd command
	if err := json.Unmarshal(log.Data, &cmd); err != nil {
		f.logger.Error("Failed to unmarshal command", zap.Error(err))
		return err
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	switch cmd.Type {
	case commandSubmitJob:
		return f.applySubmitJob(cmd.Payload)
	case commandAssignJob:
		return f.applyAssignJob(cmd.Payload)
	case commandUnassignJob:
		return f.applyUnassignJob(cmd.Payload)
	case commandCompleteJob:
		return f.applyCompleteJob(cmd.Payload)
	case commandFailJob:
		return f.applyFailJob(cmd.Payload)
	case commandSetAsideJob:
		return f.applySetAsideJob(cmd.Payload)
	case commandCancelJob:
		return f.applyCancelJob(cmd.Payload)
	case commandRetryFromDLQ:
		return f.applyRetryFromDLQ(cmd.Payload)
	case commandDeleteOldJobs:
		return f.applyDeleteOldJobs(cmd.Payload)
	case commandRegisterWorker:
		return f.applyRegisterWorker(cmd.Payload)
	case commandRemoveWorker:
		return f.applyRemoveWorker(cmd.Payload)
	case commandSetLeader:
		return f.applySetLeader(cmd.Payload)
	default:
		err := fmt.Errorf("unknown command type: %s", cmd.Type)
		f.logger.Error("Unknown command", zap.Error(err))
		return err
	}
}

func (f *FSM) applySubmitJob(payload json.RawMessage) any {
	var p submitJobPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal submitJobPayload: %w", err)
	}

	f.jobs[p.Job.ID] = p.Job
	f.unfinished[p.Job.ID] = p.Job
	f.logger.Debug("Job submitted", zap.String("job_id", p.Job.ID))

	f.metrics.JobsTotal.WithLabelValues(p.Job.Status.String()).Inc()

	return nil
}

func (f *FSM) jobOnAttempt(jobID string, attempt int64) (*job.Job, error) {
	j, exists := f.jobs[jobID]
	if !exists {
		return nil, fmt.Errorf("job %w: %s", ErrNotFound, jobID)
	}
	if j.Attempt != attempt {
		return nil, fmt.Errorf("job %s is on attempt %d, not %d", jobID, j.Attempt, attempt)
	}
	return j, nil
}

func (f *FSM) applyAssignJob(payload json.RawMessage) any {
	var p assignJobPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal assignJobPayload: %w", err)
	}

	job, exists := f.jobs[p.JobID]
	if !exists {
		return fmt.Errorf("AssignJob: job not found: %s", p.JobID)
	}

	if _, exists := f.workers[p.WorkerID]; !exists {
		return fmt.Errorf("AssignJob: worker not registered: %s", p.WorkerID)
	}

	if err := job.Assign(p.WorkerID); err != nil {
		return fmt.Errorf("failed to assign job %s to worker %s: %w", p.JobID, p.WorkerID, err)
	}

	f.logger.Debug("Job assigned",
		zap.String("job_id", p.JobID),
		zap.String("worker_id", p.WorkerID))
	assigned := *job
	return &assigned
}

func (f *FSM) applyUnassignJob(payload json.RawMessage) any {
	var p unassignJobPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal unassignJobPayload: %w", err)
	}

	j, err := f.jobOnAttempt(p.JobID, p.Attempt)
	if err != nil {
		return fmt.Errorf("UnassignJob: %w", err)
	}

	if j.Status != job.StatusAssigned {
		return fmt.Errorf("cannot unassign job %s in status %s", p.JobID, j.Status)
	}

	j.Status = job.StatusPending
	j.AssignedTo = ""

	f.logger.Debug("Job unassigned (rollback)",
		zap.String("job_id", p.JobID))
	return nil
}

func (f *FSM) applyCompleteJob(payload json.RawMessage) any {
	var p completeJobPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal completeJobPayload: %w", err)
	}

	job, err := f.jobOnAttempt(p.JobID, p.Attempt)
	if err != nil {
		return fmt.Errorf("CompleteJob: %w", err)
	}
	if job.AssignedTo != p.WorkerID {
		return fmt.Errorf("CompleteJob: job %s is assigned to %q, not %q", p.JobID, job.AssignedTo, p.WorkerID)
	}

	if err := job.Complete(p.Result, p.At); err != nil {
		return fmt.Errorf("failed to complete job %s: %w", p.JobID, err)
	}
	delete(f.unfinished, p.JobID)

	f.logger.Debug("Job completed", zap.String("job_id", p.JobID))

	f.metrics.JobsTotal.WithLabelValues("completed").Inc()
	f.metrics.JobDuration.Observe(float64(p.Result.DurationMs) / 1000)

	return nil
}

func (f *FSM) applyFailJob(payload json.RawMessage) any {
	var p failJobPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal failJobPayload: %w", err)
	}

	j, err := f.jobOnAttempt(p.JobID, p.Attempt)
	if err != nil {
		return fmt.Errorf("FailJob: %w", err)
	}
	if j.AssignedTo != p.WorkerID {
		return fmt.Errorf("FailJob: job %s is assigned to %q, not %q", p.JobID, j.AssignedTo, p.WorkerID)
	}

	return f.failJob(j, p.Error, p.At, p.DueAt)
}

func (f *FSM) failJob(j *job.Job, errMsg string, at, dueAt time.Time) error {
	if err := j.Fail(errMsg, at, dueAt); err != nil {
		return fmt.Errorf("failed to mark job %s as failed: %w", j.ID, err)
	}

	if j.Status == job.StatusFailed {
		f.deadLetter(j)
	}

	f.logger.Debug("Job failed",
		zap.String("job_id", j.ID),
		zap.String("error", errMsg),
		zap.Int("failed_attempts", j.FailedAttempts),
		zap.Int("max_attempts", j.MaxAttempts))

	f.metrics.JobsTotal.WithLabelValues("failed").Inc()
	return nil
}

func (f *FSM) deadLetter(j *job.Job) {
	delete(f.unfinished, j.ID)
	f.deadLetterQueue[j.ID] = j
	f.metrics.DLQMovements.Inc()
	f.logger.Info("Job moved to dead letter queue",
		zap.String("job_id", j.ID),
		zap.Int("failed_attempts", j.FailedAttempts),
		zap.Int("max_attempts", j.MaxAttempts))
}

func (f *FSM) applySetAsideJob(payload json.RawMessage) any {
	var p setAsideJobPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal setAsideJobPayload: %w", err)
	}

	j, exists := f.jobs[p.JobID]
	if !exists {
		return fmt.Errorf("SetAsideJob: job %w: %s", ErrNotFound, p.JobID)
	}
	if err := j.SetAside(p.Error, p.At); err != nil {
		return fmt.Errorf("failed to set aside job %s: %w", p.JobID, err)
	}
	f.deadLetter(j)
	return nil
}

func (f *FSM) applyCancelJob(payload json.RawMessage) any {
	var p cancelJobPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal cancelJobPayload: %w", err)
	}

	j, exists := f.jobs[p.JobID]
	if !exists {
		return fmt.Errorf("CancelJob: job %w: %s", ErrNotFound, p.JobID)
	}
	if err := j.Cancel(p.At); err != nil {
		return fmt.Errorf("failed to cancel job %s: %w", p.JobID, err)
	}
	delete(f.unfinished, p.JobID)

	f.logger.Debug("Job cancelled", zap.String("job_id", p.JobID))
	return nil
}

func (f *FSM) applyRetryFromDLQ(payload json.RawMessage) any {
	var p retryFromDLQPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal retryFromDLQPayload: %w", err)
	}

	j, exists := f.deadLetterQueue[p.JobID]
	if !exists {
		return fmt.Errorf("RetryFromDLQ: dead-lettered job %w: %s", ErrNotFound, p.JobID)
	}

	delete(f.deadLetterQueue, p.JobID)
	f.unfinished[p.JobID] = j

	j.Status = job.StatusPending
	j.AssignedTo = ""
	j.ErrorMessage = ""
	j.Result = nil
	j.FailedAttempts = 0
	j.DueAt = p.At

	f.logger.Info("Job removed from DLQ and reset for retry",
		zap.String("job_id", p.JobID))
	return nil
}

func (f *FSM) applyDeleteOldJobs(payload json.RawMessage) any {
	var p deleteOldJobsPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal deleteOldJobsPayload: %w", err)
	}

	before := len(f.jobs)
	maps.DeleteFunc(f.jobs, func(_ string, j *job.Job) bool { return j.EndedForGoodBy(p.EndedBy) })
	f.logger.Debug("Old jobs deleted", zap.Int("count", before-len(f.jobs)))
	return nil
}

func (f *FSM) applyRegisterWorker(payload json.RawMessage) any {
	var p registerWorkerPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal registerWorkerPayload: %w", err)
	}

	f.workers[p.Worker.ID] = p.Worker
	f.logger.Debug("Worker registered", zap.String("worker_id", p.Worker.ID))
	return nil
}

func (f *FSM) applyRemoveWorker(payload json.RawMessage) any {
	var p removeWorkerPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal removeWorkerPayload: %w", err)
	}

	delete(f.workers, p.WorkerID)

	for _, j := range f.unfinished {
		if j.AssignedTo != p.WorkerID || j.Status != job.StatusAssigned {
			continue
		}
		if err := f.failJob(j, fmt.Sprintf("worker %s failed", p.WorkerID), p.At, p.At); err != nil {
			return err
		}
	}
	f.logger.Debug("Worker removed", zap.String("worker_id", p.WorkerID))
	return nil
}

func (f *FSM) applySetLeader(payload json.RawMessage) any {
	var p setLeaderPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal setLeaderPayload: %w", err)
	}
	f.leader = p
	return nil
}

// LeaderGRPCAddr returns the gRPC address announced by the Raft leader with
// this node ID, or "" if that leader has not announced one yet. Right after an
// election the stored address still belongs to the previous leader.
func (f *FSM) LeaderGRPCAddr(leaderID string) string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if leaderID == "" || f.leader.NodeID != leaderID {
		return ""
	}
	return f.leader.GRPCAddr
}

// Jobs are handed out as copies, because Apply keeps changing the originals.
// The copies share Body and Result, which Apply replaces but never modifies.

func (f *FSM) Job(id string) (*job.Job, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return copyOf(f.jobs, id)
}

func (f *FSM) ListJobs() []*job.Job {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return copyAll(f.jobs)
}

// UnfinishedJobs returns the pending and assigned jobs.
func (f *FSM) UnfinishedJobs() []*job.Job {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return copyAll(f.unfinished)
}

// AnyEndedForGoodBy reports whether DeleteOldJobs would delete a job.
func (f *FSM) AnyEndedForGoodBy(at time.Time) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	for _, j := range f.jobs {
		if j.EndedForGoodBy(at) {
			return true
		}
	}
	return false
}

func copyOf(jobs map[string]*job.Job, id string) (*job.Job, error) {
	j, exists := jobs[id]
	if !exists {
		return nil, ErrNotFound
	}
	c := *j
	return &c, nil
}

func copyAll(jobs map[string]*job.Job) []*job.Job {
	copies := make([]*job.Job, 0, len(jobs))
	for _, j := range jobs {
		c := *j
		copies = append(copies, &c)
	}
	return copies
}

func (f *FSM) JobCounts() (pending, assigned, dead int) {
	f.mu.RLock()
	defer f.mu.RUnlock()

	for _, j := range f.unfinished {
		switch j.Status {
		case job.StatusPending:
			pending++
		case job.StatusAssigned:
			assigned++
		}
	}
	return pending, assigned, len(f.deadLetterQueue)
}

func (f *FSM) Worker(id string) (*WorkerInfo, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()

	w, exists := f.workers[id]
	if !exists {
		return nil, ErrNotFound
	}
	return w, nil
}

func (f *FSM) ListWorkers() []*WorkerInfo {
	f.mu.RLock()
	defer f.mu.RUnlock()

	workers := make([]*WorkerInfo, 0, len(f.workers))
	for _, w := range f.workers {
		workers = append(workers, w)
	}
	return workers
}

func (f *FSM) ListDLQJobs() []*job.Job {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return copyAll(f.deadLetterQueue)
}
