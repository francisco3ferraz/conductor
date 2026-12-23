package consensus

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/storage"
)

// ApplyCommand is a helper to apply commands to the Raft cluster
type ApplyCommand struct {
	raft         *RaftNode
	applyTimeout time.Duration
}

// NewApplyCommand creates a new command applier
func NewApplyCommand(raftNode *RaftNode, applyTimeout time.Duration) *ApplyCommand {
	return &ApplyCommand{
		raft:         raftNode,
		applyTimeout: applyTimeout,
	}
}

// apply writes one command to the Raft log and waits for the FSM's answer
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

// SubmitJob submits a new job to the cluster
func (a *ApplyCommand) SubmitJob(j *job.Job) error {
	return a.apply(CommandSubmitJob, SubmitJobPayload{Job: j})
}

// AssignJob assigns a job to a worker
func (a *ApplyCommand) AssignJob(jobID, workerID string) error {
	return a.apply(CommandAssignJob, AssignJobPayload{JobID: jobID, WorkerID: workerID})
}

// StartJob records that workerID began executing a job at startedAt
func (a *ApplyCommand) StartJob(jobID, workerID string, startedAt time.Time) error {
	return a.apply(CommandStartJob, StartJobPayload{JobID: jobID, WorkerID: workerID, StartedAt: startedAt})
}

// UnassignJob unassigns a job from a worker (rollback operation)
func (a *ApplyCommand) UnassignJob(jobID string) error {
	return a.apply(CommandUnassignJob, UnassignJobPayload{JobID: jobID})
}

// CompleteJob marks a job as completed by workerID's attempt
func (a *ApplyCommand) CompleteJob(jobID, workerID string, result *job.Result) error {
	return a.apply(CommandCompleteJob, CompleteJobPayload{JobID: jobID, WorkerID: workerID, Result: result, At: time.Now()})
}

// FailJob records that workerID's attempt at a job failed
func (a *ApplyCommand) FailJob(jobID, workerID, errorMsg string) error {
	return a.apply(CommandFailJob, FailJobPayload{JobID: jobID, WorkerID: workerID, Error: errorMsg, At: time.Now()})
}

// CancelJob marks a job as cancelled; it is never retried
func (a *ApplyCommand) CancelJob(jobID string) error {
	return a.apply(CommandCancelJob, CancelJobPayload{JobID: jobID, At: time.Now()})
}

// RetryFromDLQ retries a job from the dead letter queue
func (a *ApplyCommand) RetryFromDLQ(jobID string) error {
	return a.apply(CommandRetryFromDLQ, RetryFromDLQPayload{JobID: jobID})
}

// RegisterWorker registers a new worker
func (a *ApplyCommand) RegisterWorker(worker *storage.WorkerInfo) error {
	return a.apply(CommandRegisterWorker, RegisterWorkerPayload{Worker: worker})
}

// SetLeader announces the gRPC address of the leader with this node ID
func (a *ApplyCommand) SetLeader(nodeID, grpcAddr string) error {
	return a.apply(CommandSetLeader, SetLeaderPayload{NodeID: nodeID, GRPCAddr: grpcAddr})
}

// RemoveWorker removes a worker from the cluster
func (a *ApplyCommand) RemoveWorker(workerID string) error {
	return a.apply(CommandRemoveWorker, RemoveWorkerPayload{WorkerID: workerID})
}
