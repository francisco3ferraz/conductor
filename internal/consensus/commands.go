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
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal %s payload: %w", cmdType, err)
	}

	cmdBytes, err := json.Marshal(Command{Type: cmdType, Payload: payloadBytes})
	if err != nil {
		return fmt.Errorf("failed to marshal %s command: %w", cmdType, err)
	}

	return a.raft.Apply(cmdBytes, a.applyTimeout)
}

func (a *ApplyCommand) SubmitJob(j *job.Job) error {
	return a.apply(CommandSubmitJob, SubmitJobPayload{Job: j})
}

func (a *ApplyCommand) AssignJob(jobID, workerID string) error {
	return a.apply(CommandAssignJob, AssignJobPayload{JobID: jobID, WorkerID: workerID})
}

func (a *ApplyCommand) StartJob(jobID, workerID string, startedAt time.Time) error {
	return a.apply(CommandStartJob, StartJobPayload{JobID: jobID, WorkerID: workerID, StartedAt: startedAt})
}

// UnassignJob returns an assigned job to pending without spending an attempt.
func (a *ApplyCommand) UnassignJob(jobID string) error {
	return a.apply(CommandUnassignJob, UnassignJobPayload{JobID: jobID})
}

func (a *ApplyCommand) CompleteJob(jobID, workerID string, result *job.Result) error {
	return a.apply(CommandCompleteJob, CompleteJobPayload{JobID: jobID, WorkerID: workerID, Result: result, At: time.Now()})
}

// FailJob spends one attempt: the job is retried if it has attempts left.
func (a *ApplyCommand) FailJob(jobID, workerID, errorMsg string) error {
	return a.apply(CommandFailJob, FailJobPayload{JobID: jobID, WorkerID: workerID, Error: errorMsg, At: time.Now()})
}

// CancelJob is final: a cancelled job is never retried.
func (a *ApplyCommand) CancelJob(jobID string) error {
	return a.apply(CommandCancelJob, CancelJobPayload{JobID: jobID, At: time.Now()})
}

func (a *ApplyCommand) RetryFromDLQ(jobID string) error {
	return a.apply(CommandRetryFromDLQ, RetryFromDLQPayload{JobID: jobID})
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
