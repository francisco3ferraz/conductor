package consensus

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
)

// Applier writes commands to the Raft log. Each method returns once the command
// is committed and this node's FSM has accepted or refused it.
type Applier struct {
	raft    *RaftNode
	timeout time.Duration
}

func NewApplier(raftNode *RaftNode, timeout time.Duration) *Applier {
	return &Applier{raft: raftNode, timeout: timeout}
}

func (a *Applier) apply(cmdType string, payload any) error {
	_, err := a.applyForResponse(cmdType, payload)
	return err
}

func (a *Applier) applyForResponse(cmdType string, payload any) (any, error) {
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal %s payload: %w", cmdType, err)
	}

	cmdBytes, err := json.Marshal(command{Type: cmdType, Payload: payloadBytes})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal %s command: %w", cmdType, err)
	}

	return a.raft.Apply(cmdBytes, a.timeout)
}

func (a *Applier) SubmitJob(j *job.Job) error {
	return a.apply(commandSubmitJob, submitJobPayload{Job: j})
}

// AssignJob starts a new attempt of a pending job. The job it returns names it.
func (a *Applier) AssignJob(jobID, workerID string) (*job.Job, error) {
	resp, err := a.applyForResponse(commandAssignJob, assignJobPayload{JobID: jobID, WorkerID: workerID})
	if err != nil {
		return nil, err
	}
	return resp.(*job.Job), nil
}

// UnassignJob returns an assigned job to pending without counting a failure. A
// job that has moved on, because it was cancelled for example, is left alone and
// the error is ErrRejected.
func (a *Applier) UnassignJob(id job.AttemptID) error {
	return a.apply(commandUnassignJob, unassignJobPayload{JobID: id.JobID, Attempt: id.Attempt})
}

func (a *Applier) CompleteJob(id job.AttemptID, workerID string, result *job.Result) error {
	return a.apply(commandCompleteJob, completeJobPayload{JobID: id.JobID, Attempt: id.Attempt, WorkerID: workerID, Result: result, At: time.Now()})
}

// FailJob fails an attempt: the job is due again after wait if it has attempts left.
func (a *Applier) FailJob(id job.AttemptID, workerID, errorMsg string, wait time.Duration) error {
	now := time.Now()
	return a.apply(commandFailJob, failJobPayload{JobID: id.JobID, Attempt: id.Attempt, WorkerID: workerID, Error: errorMsg, At: now, DueAt: now.Add(wait)})
}

// SetAsideJob dead-letters a pending or assigned job, whatever attempts it has left.
func (a *Applier) SetAsideJob(jobID, errorMsg string) error {
	return a.apply(commandSetAsideJob, setAsideJobPayload{JobID: jobID, Error: errorMsg, At: time.Now()})
}

// CancelJob is final: a cancelled job is never retried.
func (a *Applier) CancelJob(jobID string) error {
	return a.apply(commandCancelJob, cancelJobPayload{JobID: jobID, At: time.Now()})
}

// RetryFromDLQ makes a dead-lettered job due now, with all its attempts back.
func (a *Applier) RetryFromDLQ(jobID string) error {
	return a.apply(commandRetryFromDLQ, retryFromDLQPayload{JobID: jobID, At: time.Now()})
}

// DeleteOldJobs deletes the jobs that completed or were cancelled at endedBy or
// earlier. Dead-lettered jobs stay, because they can still be retried.
func (a *Applier) DeleteOldJobs(endedBy time.Time) error {
	return a.apply(commandDeleteOldJobs, deleteOldJobsPayload{EndedBy: endedBy})
}

func (a *Applier) RegisterWorker(worker *WorkerInfo) error {
	return a.apply(commandRegisterWorker, registerWorkerPayload{Worker: worker})
}

func (a *Applier) SetLeader(nodeID, grpcAddr string) error {
	return a.apply(commandSetLeader, setLeaderPayload{NodeID: nodeID, GRPCAddr: grpcAddr})
}

// RemoveWorker also spends one attempt of every job the worker held. Those with
// attempts left are due again at once.
func (a *Applier) RemoveWorker(workerID string) error {
	return a.apply(commandRemoveWorker, removeWorkerPayload{WorkerID: workerID, At: time.Now()})
}
