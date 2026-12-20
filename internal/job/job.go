package job

import (
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Status represents the current state of a job
type Status int

const (
	StatusPending Status = iota
	StatusAssigned
	StatusRunning
	StatusCompleted
	StatusFailed
	StatusCancelled
)

// String returns the string representation of the status
func (s Status) String() string {
	switch s {
	case StatusPending:
		return "pending"
	case StatusAssigned:
		return "assigned"
	case StatusRunning:
		return "running"
	case StatusCompleted:
		return "completed"
	case StatusFailed:
		return "failed"
	case StatusCancelled:
		return "cancelled"
	default:
		return "unknown"
	}
}

// ParseStatus parses a string into a Status
func ParseStatus(s string) (Status, error) {
	switch s {
	case "pending":
		return StatusPending, nil
	case "assigned":
		return StatusAssigned, nil
	case "running":
		return StatusRunning, nil
	case "completed":
		return StatusCompleted, nil
	case "failed":
		return StatusFailed, nil
	case "cancelled":
		return StatusCancelled, nil
	default:
		return 0, fmt.Errorf("unknown status: %s", s)
	}
}

// Job represents a job to be executed
type Job struct {
	ID             string
	Type           Type
	Payload        []byte
	Priority       int
	Status         Status
	AssignedTo     string
	CreatedAt      time.Time
	StartedAt      time.Time
	CompletedAt    time.Time
	Result         *Result
	RetryCount     int
	MaxRetries     int
	ErrorMessage   string
	TimeoutSeconds int64 // Job timeout in seconds (0 = no timeout)
}

// New creates a new job with a globally unique ID
// nodeID should be the Raft node ID to ensure uniqueness across the cluster
func New(jobType Type, payload []byte, priority int, maxRetries int, timeoutSeconds int64, nodeID string) *Job {
	return &Job{
		ID:             generateID(nodeID),
		Type:           jobType,
		Payload:        payload,
		Priority:       priority,
		Status:         StatusPending,
		CreatedAt:      time.Now(),
		MaxRetries:     maxRetries,
		TimeoutSeconds: timeoutSeconds,
	}
}

// Assign assigns the job to a worker
func (j *Job) Assign(workerID string) error {
	if j.Status != StatusPending {
		return fmt.Errorf("cannot assign job in status %s", j.Status)
	}
	j.Status = StatusAssigned
	j.AssignedTo = workerID
	return nil
}

// Start marks the job as running since at. The caller supplies the time so
// every Raft replica records the same one.
func (j *Job) Start(at time.Time) error {
	if j.Status != StatusAssigned {
		return fmt.Errorf("cannot start job in status %s", j.Status)
	}
	j.Status = StatusRunning
	j.StartedAt = at
	return nil
}

// Complete marks the job as completed at at
func (j *Job) Complete(result *Result, at time.Time) error {
	// Allow completion from either assigned or running status
	if j.Status != StatusRunning && j.Status != StatusAssigned {
		return fmt.Errorf("cannot complete job in status %s", j.Status)
	}
	j.Status = StatusCompleted
	j.CompletedAt = at
	j.Result = result
	return nil
}

// Fail records a failed attempt: the job goes back to pending if it has
// attempts left, otherwise it is failed for good.
func (j *Job) Fail(errMsg string, at time.Time) error {
	if j.Status != StatusAssigned && j.Status != StatusRunning {
		return fmt.Errorf("cannot fail job in status %s", j.Status)
	}
	j.RetryCount++
	j.ErrorMessage = errMsg
	j.CompletedAt = at

	if j.RetryCount >= j.MaxRetries {
		j.Status = StatusFailed
		return nil
	}

	// Reset for retry
	j.Status = StatusPending
	j.AssignedTo = ""
	j.StartedAt = time.Time{}
	return nil
}

// Cancel marks the job as cancelled at at
func (j *Job) Cancel(at time.Time) error {
	if j.Status == StatusCompleted || j.Status == StatusFailed {
		return fmt.Errorf("cannot cancel job in status %s", j.Status)
	}
	j.Status = StatusCancelled
	j.CompletedAt = at
	return nil
}

// CanRetry returns true if the job can be retried
func (j *Job) CanRetry() bool {
	return j.RetryCount < j.MaxRetries
}

// Duration returns the total duration of the job
func (j *Job) Duration() time.Duration {
	if j.CompletedAt.IsZero() {
		return 0
	}
	if j.StartedAt.IsZero() {
		return j.CompletedAt.Sub(j.CreatedAt)
	}
	return j.CompletedAt.Sub(j.StartedAt)
}

// IsTimeout returns true if the job has exceeded its timeout duration
func (j *Job) IsTimeout() bool {
	if j.TimeoutSeconds == 0 {
		return false // No timeout configured
	}

	if j.Status != StatusRunning {
		return false // Only running jobs can timeout
	}

	if j.StartedAt.IsZero() {
		return false // Job hasn't started yet
	}

	elapsed := time.Since(j.StartedAt)
	timeout := time.Duration(j.TimeoutSeconds) * time.Second
	return elapsed > timeout
}

// TimeoutDuration returns the timeout duration for this job
func (j *Job) TimeoutDuration() time.Duration {
	return time.Duration(j.TimeoutSeconds) * time.Second
}

// RemainingTimeout returns the remaining timeout duration (0 if no timeout or expired)
func (j *Job) RemainingTimeout() time.Duration {
	if j.TimeoutSeconds == 0 || j.Status != StatusRunning || j.StartedAt.IsZero() {
		return 0
	}

	elapsed := time.Since(j.StartedAt)
	timeout := time.Duration(j.TimeoutSeconds) * time.Second
	remaining := timeout - elapsed

	if remaining < 0 {
		return 0
	}
	return remaining
}

// Clone creates a deep copy of the job for snapshot purposes
func (j *Job) Clone() *Job {
	if j == nil {
		return nil
	}

	// Copy the payload slice
	payloadCopy := make([]byte, len(j.Payload))
	copy(payloadCopy, j.Payload)

	// Clone the result if it exists
	var resultCopy *Result
	if j.Result != nil {
		outputCopy := make([]byte, len(j.Result.Output))
		copy(outputCopy, j.Result.Output)
		resultCopy = &Result{
			Success:    j.Result.Success,
			Output:     outputCopy,
			Error:      j.Result.Error,
			DurationMs: j.Result.DurationMs,
		}
	}

	return &Job{
		ID:             j.ID,
		Type:           j.Type,
		Payload:        payloadCopy,
		Priority:       j.Priority,
		Status:         j.Status,
		AssignedTo:     j.AssignedTo,
		CreatedAt:      j.CreatedAt,
		StartedAt:      j.StartedAt,
		CompletedAt:    j.CompletedAt,
		Result:         resultCopy,
		RetryCount:     j.RetryCount,
		MaxRetries:     j.MaxRetries,
		ErrorMessage:   j.ErrorMessage,
		TimeoutSeconds: j.TimeoutSeconds,
	}
}

// generateID generates a unique job ID with node ID for distributed uniqueness
// Uses UUID to ensure uniqueness even across process restarts and multiple nodes
func generateID(nodeID string) string {
	// Combine nodeID + nanosecond timestamp + UUID for guaranteed uniqueness
	return fmt.Sprintf("job-%s-%d-%s",
		nodeID,
		time.Now().UnixNano(),
		uuid.New().String()[:8])
}
