package consensus

import (
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/metrics"
	"github.com/francisco3ferraz/conductor/internal/storage"
	"github.com/hashicorp/raft"
	"go.uber.org/zap"
)

// FSM implements the Raft finite state machine
// It maintains the replicated state for jobs and workers
type FSM struct {
	mu              sync.RWMutex
	jobs            map[string]*job.Job
	workers         map[string]*storage.WorkerInfo
	deadLetterQueue map[string]*job.Job // Jobs that exhausted retries
	logger          *zap.Logger
	metrics         *metrics.Metrics
	leader          SetLeaderPayload
}

// Command types for state machine operations
const (
	CommandSubmitJob      = "submit_job"
	CommandAssignJob      = "assign_job"
	CommandStartJob       = "start_job"
	CommandUnassignJob    = "unassign_job"
	CommandCompleteJob    = "complete_job"
	CommandFailJob        = "fail_job"
	CommandCancelJob      = "cancel_job"
	CommandRetryFromDLQ   = "retry_from_dlq"
	CommandRegisterWorker = "register_worker"
	CommandRemoveWorker   = "remove_worker"
	CommandSetLeader      = "set_leader"
)

// Command represents a state machine command
type Command struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

// SubmitJobPayload is the payload for submitting a job
type SubmitJobPayload struct {
	Job *job.Job `json:"job"`
}

// AssignJobPayload is the payload for assigning a job
type AssignJobPayload struct {
	JobID    string `json:"job_id"`
	WorkerID string `json:"worker_id"`
}

// StartJobPayload records that the assigned worker began executing a job.
// StartedAt is set by the leader, so all replicas store the same time.
type StartJobPayload struct {
	JobID     string    `json:"job_id"`
	Attempt   int64     `json:"attempt"`
	WorkerID  string    `json:"worker_id"`
	StartedAt time.Time `json:"started_at"`
}

// UnassignJobPayload is the payload for unassigning a job (rollback)
type UnassignJobPayload struct {
	JobID   string `json:"job_id"`
	Attempt int64  `json:"attempt"`
}

// CompleteJobPayload is the payload for completing a job. WorkerID is the
// worker whose attempt this is; it must match the job's current assignee.
// At, like every time in a payload, is set by the leader so all replicas
// store the same time.
type CompleteJobPayload struct {
	JobID    string      `json:"job_id"`
	Attempt  int64       `json:"attempt"`
	WorkerID string      `json:"worker_id"`
	Result   *job.Result `json:"result"`
	At       time.Time   `json:"at"`
}

// FailJobPayload is the payload for failing a job. WorkerID is the worker
// whose attempt failed; it must match the job's current assignee.
type FailJobPayload struct {
	JobID    string    `json:"job_id"`
	Attempt  int64     `json:"attempt"`
	WorkerID string    `json:"worker_id"`
	Error    string    `json:"error"`
	At       time.Time `json:"at"`
}

// CancelJobPayload is the payload for cancelling a job
type CancelJobPayload struct {
	JobID string    `json:"job_id"`
	At    time.Time `json:"at"`
}

// RetryFromDLQPayload is the payload for retrying a job from DLQ
type RetryFromDLQPayload struct {
	JobID string `json:"job_id"`
}

// RegisterWorkerPayload is the payload for registering a worker
type RegisterWorkerPayload struct {
	Worker *storage.WorkerInfo `json:"worker"`
}

// RemoveWorkerPayload is the payload for removing a worker
type RemoveWorkerPayload struct {
	WorkerID string    `json:"worker_id"`
	At       time.Time `json:"at"`
}

// SetLeaderPayload records where a leader serves gRPC. Raft only knows each
// node's Raft address, so followers need this to forward client requests.
type SetLeaderPayload struct {
	NodeID   string `json:"node_id"`
	GRPCAddr string `json:"grpc_addr"`
}

// NewFSM creates a new finite state machine
func NewFSM(metrics *metrics.Metrics, logger *zap.Logger) *FSM {
	return &FSM{
		jobs:            make(map[string]*job.Job),
		workers:         make(map[string]*storage.WorkerInfo),
		deadLetterQueue: make(map[string]*job.Job),
		logger:          logger,
		metrics:         metrics,
	}
}

// Apply applies a Raft log entry to the FSM
func (f *FSM) Apply(log *raft.Log) interface{} {
	var cmd Command
	if err := json.Unmarshal(log.Data, &cmd); err != nil {
		f.logger.Error("Failed to unmarshal command", zap.Error(err))
		return err
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	switch cmd.Type {
	case CommandSubmitJob:
		return f.applySubmitJob(cmd.Payload)
	case CommandAssignJob:
		return f.applyAssignJob(cmd.Payload)
	case CommandStartJob:
		return f.applyStartJob(cmd.Payload)
	case CommandUnassignJob:
		return f.applyUnassignJob(cmd.Payload)
	case CommandCompleteJob:
		return f.applyCompleteJob(cmd.Payload)
	case CommandFailJob:
		return f.applyFailJob(cmd.Payload)
	case CommandCancelJob:
		return f.applyCancelJob(cmd.Payload)
	case CommandRetryFromDLQ:
		return f.applyRetryFromDLQ(cmd.Payload)
	case CommandRegisterWorker:
		return f.applyRegisterWorker(cmd.Payload)
	case CommandRemoveWorker:
		return f.applyRemoveWorker(cmd.Payload)
	case CommandSetLeader:
		return f.applySetLeader(cmd.Payload)
	default:
		err := fmt.Errorf("unknown command type: %s", cmd.Type)
		f.logger.Error("Unknown command", zap.Error(err))
		return err
	}
}

func (f *FSM) applySubmitJob(payload json.RawMessage) interface{} {
	var p SubmitJobPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal SubmitJobPayload: %w", err)
	}

	f.jobs[p.Job.ID] = p.Job
	f.logger.Debug("Job submitted", zap.String("job_id", p.Job.ID))

	// Record metrics
	if f.metrics != nil {
		f.metrics.JobsTotal.WithLabelValues(p.Job.Type.String(), p.Job.Status.String()).Inc()
	}

	return nil
}

// jobOnAttempt returns a job if attempt is its current one. It is called while
// applying, not before proposing, because the job can change in between.
func (f *FSM) jobOnAttempt(jobID string, attempt int64) (*job.Job, error) {
	j, exists := f.jobs[jobID]
	if !exists {
		return nil, fmt.Errorf("job %w: %s", storage.ErrNotFound, jobID)
	}
	if j.Attempt != attempt {
		return nil, fmt.Errorf("job %s is on attempt %d, not %d", jobID, j.Attempt, attempt)
	}
	return j, nil
}

// applyAssignJob responds with a copy of the assigned job, so the leader pushes
// the attempt this command created even if the job has changed since.
func (f *FSM) applyAssignJob(payload json.RawMessage) interface{} {
	var p AssignJobPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal AssignJobPayload: %w", err)
	}

	job, exists := f.jobs[p.JobID]
	if !exists {
		return fmt.Errorf("AssignJob: job not found: %s", p.JobID)
	}

	// The worker may have been removed after the leader picked it. Its removal
	// has already failed its jobs, so nothing would ever free this one.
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

func (f *FSM) applyStartJob(payload json.RawMessage) interface{} {
	var p StartJobPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal StartJobPayload: %w", err)
	}

	j, err := f.jobOnAttempt(p.JobID, p.Attempt)
	if err != nil {
		return fmt.Errorf("StartJob: %w", err)
	}
	if j.AssignedTo != p.WorkerID {
		return fmt.Errorf("StartJob: job %s is assigned to %q, not %q", p.JobID, j.AssignedTo, p.WorkerID)
	}
	if err := j.Start(p.StartedAt); err != nil {
		return fmt.Errorf("failed to start job %s: %w", p.JobID, err)
	}

	f.logger.Debug("Job running", zap.String("job_id", p.JobID), zap.String("worker_id", p.WorkerID))
	return nil
}

func (f *FSM) applyUnassignJob(payload json.RawMessage) interface{} {
	var p UnassignJobPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal UnassignJobPayload: %w", err)
	}

	j, err := f.jobOnAttempt(p.JobID, p.Attempt)
	if err != nil {
		return fmt.Errorf("UnassignJob: %w", err)
	}

	// Only unassign if currently assigned (prevents double unassign)
	if j.Status != job.StatusAssigned {
		f.logger.Warn("Attempted to unassign job not in assigned status",
			zap.String("job_id", p.JobID),
			zap.String("current_status", j.Status.String()))
		return nil // Not an error, just a no-op
	}

	// Reset job to pending state for reassignment
	j.Status = job.StatusPending
	j.AssignedTo = ""

	f.logger.Debug("Job unassigned (rollback)",
		zap.String("job_id", p.JobID))
	return nil
}

func (f *FSM) applyCompleteJob(payload json.RawMessage) interface{} {
	var p CompleteJobPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal CompleteJobPayload: %w", err)
	}

	job, err := f.jobOnAttempt(p.JobID, p.Attempt)
	if err != nil {
		return fmt.Errorf("CompleteJob: %w", err)
	}
	if job.AssignedTo != p.WorkerID {
		return fmt.Errorf("CompleteJob: job %s is assigned to %q, not %q", p.JobID, job.AssignedTo, p.WorkerID)
	}

	// Calculate duration if job has started
	var duration float64
	if !job.StartedAt.IsZero() {
		duration = p.At.Sub(job.StartedAt).Seconds()
	}

	if err := job.Complete(p.Result, p.At); err != nil {
		return fmt.Errorf("failed to complete job %s: %w", p.JobID, err)
	}

	f.logger.Debug("Job completed", zap.String("job_id", p.JobID))

	// Record metrics
	if f.metrics != nil {
		f.metrics.UpdateJobMetrics(job.Type.String(), "completed", duration)
	}

	return nil
}

func (f *FSM) applyFailJob(payload json.RawMessage) interface{} {
	var p FailJobPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal FailJobPayload: %w", err)
	}

	j, err := f.jobOnAttempt(p.JobID, p.Attempt)
	if err != nil {
		return fmt.Errorf("FailJob: %w", err)
	}
	if j.AssignedTo != p.WorkerID {
		return fmt.Errorf("FailJob: job %s is assigned to %q, not %q", p.JobID, j.AssignedTo, p.WorkerID)
	}

	return f.failJob(j, p.Error, p.At)
}

// failJob spends one attempt of j: it is retried, or dead-lettered if that was
// its last one.
func (f *FSM) failJob(j *job.Job, errMsg string, at time.Time) error {
	if err := j.Fail(errMsg, at); err != nil {
		return fmt.Errorf("failed to mark job %s as failed: %w", j.ID, err)
	}

	// A job out of attempts enters the DLQ in this same log entry, so no
	// replica ever sees it failed but not dead-lettered.
	if j.Status == job.StatusFailed {
		f.deadLetterQueue[j.ID] = j
		f.logger.Info("Job moved to dead letter queue",
			zap.String("job_id", j.ID),
			zap.Int("retry_count", j.RetryCount),
			zap.Int("max_retries", j.MaxRetries))
	}

	f.logger.Debug("Job failed",
		zap.String("job_id", j.ID),
		zap.String("error", errMsg),
		zap.Int("retry_count", j.RetryCount),
		zap.Int("max_retries", j.MaxRetries))

	// Record metrics
	if f.metrics != nil {
		f.metrics.UpdateJobMetrics(j.Type.String(), "failed", 0)
		if j.Status == job.StatusFailed {
			f.metrics.DLQMovements.Inc()
		}
	}

	return nil
}

func (f *FSM) applyCancelJob(payload json.RawMessage) interface{} {
	var p CancelJobPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal CancelJobPayload: %w", err)
	}

	j, exists := f.jobs[p.JobID]
	if !exists {
		return fmt.Errorf("CancelJob: job %w: %s", storage.ErrNotFound, p.JobID)
	}
	if err := j.Cancel(p.At); err != nil {
		return fmt.Errorf("failed to cancel job %s: %w", p.JobID, err)
	}

	f.logger.Debug("Job cancelled", zap.String("job_id", p.JobID))
	return nil
}

func (f *FSM) applyRetryFromDLQ(payload json.RawMessage) interface{} {
	var p RetryFromDLQPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal RetryFromDLQPayload: %w", err)
	}

	j, exists := f.deadLetterQueue[p.JobID]
	if !exists {
		return fmt.Errorf("RetryFromDLQ: dead-lettered job %w: %s", storage.ErrNotFound, p.JobID)
	}

	// Remove from DLQ
	delete(f.deadLetterQueue, p.JobID)

	// Reset job state for retry
	j.Status = job.StatusPending
	j.AssignedTo = ""
	j.ErrorMessage = ""
	j.Result = nil
	j.RetryCount = 0 // Reset retry count for manual retry

	f.logger.Info("Job removed from DLQ and reset for retry",
		zap.String("job_id", p.JobID))
	return nil
}

func (f *FSM) applyRegisterWorker(payload json.RawMessage) interface{} {
	var p RegisterWorkerPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal RegisterWorkerPayload: %w", err)
	}

	f.workers[p.Worker.ID] = p.Worker
	f.logger.Debug("Worker registered", zap.String("worker_id", p.Worker.ID))
	return nil
}

func (f *FSM) applyRemoveWorker(payload json.RawMessage) interface{} {
	var p RemoveWorkerPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal RemoveWorkerPayload: %w", err)
	}

	delete(f.workers, p.WorkerID)

	// The jobs fail in this same log entry, so a leader that dies here cannot
	// leave them assigned to a worker nobody lists. Replicas visit them in
	// different orders, which is safe because no job's outcome depends on another's.
	for _, j := range f.jobs {
		if j.AssignedTo != p.WorkerID || (j.Status != job.StatusAssigned && j.Status != job.StatusRunning) {
			continue
		}
		if err := f.failJob(j, fmt.Sprintf("worker %s failed", p.WorkerID), p.At); err != nil {
			return err
		}
	}
	f.logger.Debug("Worker removed", zap.String("worker_id", p.WorkerID))
	return nil
}

func (f *FSM) applySetLeader(payload json.RawMessage) interface{} {
	var p SetLeaderPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal SetLeaderPayload: %w", err)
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

// Snapshot creates a snapshot of the current state
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	return f.CreateSnapshot()
}

// Restore restores the FSM from a snapshot
func (f *FSM) Restore(rc io.ReadCloser) error {
	return f.RestoreFromSnapshot(rc)
}

// Jobs are handed out as copies, because Apply keeps changing the originals.
// The copies share Payload and Result, which Apply replaces but never modifies.

func (f *FSM) GetJob(id string) (*job.Job, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return copyOf(f.jobs, id)
}

func (f *FSM) ListJobs() []*job.Job {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return copyAll(f.jobs)
}

func copyOf(jobs map[string]*job.Job, id string) (*job.Job, error) {
	j, exists := jobs[id]
	if !exists {
		return nil, storage.ErrNotFound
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

// JobCounts returns how many jobs are pending, assigned or running, and in
// the dead letter queue.
func (f *FSM) JobCounts() (pending, active, dead int) {
	f.mu.RLock()
	defer f.mu.RUnlock()

	for _, j := range f.jobs {
		switch j.Status {
		case job.StatusPending:
			pending++
		case job.StatusAssigned, job.StatusRunning:
			active++
		}
	}
	return pending, active, len(f.deadLetterQueue)
}

// GetWorker returns a registered worker, or storage.ErrNotFound.
func (f *FSM) GetWorker(id string) (*storage.WorkerInfo, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()

	w, exists := f.workers[id]
	if !exists {
		return nil, storage.ErrNotFound
	}
	return w, nil
}

// ListWorkers lists all workers (read-only)
func (f *FSM) ListWorkers() []*storage.WorkerInfo {
	f.mu.RLock()
	defer f.mu.RUnlock()

	workers := make([]*storage.WorkerInfo, 0, len(f.workers))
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
