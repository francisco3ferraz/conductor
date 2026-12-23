package consensus

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/storage"
)

// ApplyCommand writes commands to the Raft log. Each method returns once the
// command is committed and this node's FSM has accepted or refused it.
type ApplyCommand struct {
	raft         *RaftNode
	applyTimeout time.Duration
}

func NewApplyCommand(raftNode *RaftNode, applyTimeout time.Duration) *ApplyCommand {
	return &ApplyCommand{
		raft:         raftNode,
		applyTimeout: applyTimeout,
	}
}

func (a *ApplyCommand) apply(cmdType string, payload any) error {
	_, err := a.applyForResponse(cmdType, payload)
	return err
}

func (a *ApplyCommand) applyForResponse(cmdType string, payload any) (any, error) {
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal %s payload: %w", cmdType, err)
	}

	cmdBytes, err := json.Marshal(Command{Type: cmdType, Payload: payloadBytes})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal %s command: %w", cmdType, err)
	}

	return a.raft.Apply(cmdBytes, a.applyTimeout)
}

func (a *ApplyCommand) SubmitJob(j *job.Job) error {
	return a.apply(CommandSubmitJob, SubmitJobPayload{Job: j})
}

// AssignJob starts a new attempt of a pending job. The job it returns names it.
func (a *ApplyCommand) AssignJob(jobID, workerID string) (*job.Job, error) {
	resp, err := a.applyForResponse(CommandAssignJob, AssignJobPayload{JobID: jobID, WorkerID: workerID})
	if err != nil {
		return nil, err
	}
	return resp.(*job.Job), nil
}

func (a *ApplyCommand) StartJob(id job.AttemptID, workerID string, startedAt time.Time) error {
	return a.apply(CommandStartJob, StartJobPayload{JobID: id.JobID, Attempt: id.Attempt, WorkerID: workerID, StartedAt: startedAt})
}

// UnassignJob returns an assigned job to pending without counting a failure. A
// job that has moved on, because its worker already started it for example, is
// left alone and the error is ErrRejected.
func (a *ApplyCommand) UnassignJob(id job.AttemptID) error {
	return a.apply(CommandUnassignJob, UnassignJobPayload{JobID: id.JobID, Attempt: id.Attempt})
}

func (a *ApplyCommand) CompleteJob(id job.AttemptID, workerID string, result *job.Result) error {
	return a.apply(CommandCompleteJob, CompleteJobPayload{JobID: id.JobID, Attempt: id.Attempt, WorkerID: workerID, Result: result, At: time.Now()})
}

// FailJob fails an attempt: the job is retried if it has attempts left.
func (a *ApplyCommand) FailJob(id job.AttemptID, workerID, errorMsg string) error {
	return a.apply(CommandFailJob, FailJobPayload{JobID: id.JobID, Attempt: id.Attempt, WorkerID: workerID, Error: errorMsg, At: time.Now()})
}

// CancelJob is final: a cancelled job is never retried.
func (a *ApplyCommand) CancelJob(jobID string) error {
	return a.apply(CommandCancelJob, CancelJobPayload{JobID: jobID, At: time.Now()})
}

func (a *ApplyCommand) RetryFromDLQ(jobID string) error {
	return a.apply(CommandRetryFromDLQ, RetryFromDLQPayload{JobID: jobID})
}

// DeleteOldJobs deletes the jobs that completed or were cancelled at endedBy or
// earlier. Dead-lettered jobs stay, because they can still be retried.
func (a *ApplyCommand) DeleteOldJobs(endedBy time.Time) error {
	return a.apply(CommandDeleteOldJobs, DeleteOldJobsPayload{EndedBy: endedBy})
}

func (a *ApplyCommand) RegisterWorker(worker *storage.WorkerInfo) error {
	return a.apply(CommandRegisterWorker, RegisterWorkerPayload{Worker: worker})
}

// SetLeader announces the leader's gRPC address, which Raft does not know.
func (a *ApplyCommand) SetLeader(nodeID, grpcAddr string) error {
	return a.apply(CommandSetLeader, SetLeaderPayload{NodeID: nodeID, GRPCAddr: grpcAddr})
}

// RemoveWorker also spends one attempt of every job the worker held.
func (a *ApplyCommand) RemoveWorker(workerID string) error {
	return a.apply(CommandRemoveWorker, RemoveWorkerPayload{WorkerID: workerID, At: time.Now()})
}
