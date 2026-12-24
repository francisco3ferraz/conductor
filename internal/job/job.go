// Package job defines a job and the status changes it allows.
package job

import (
	"bytes"
	"fmt"
	"time"

	"github.com/google/uuid"
)

type Status int

const (
	StatusPending Status = iota
	StatusAssigned
	StatusRunning
	StatusCompleted
	StatusFailed
	StatusCancelled
)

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

type Job struct {
	ID             string
	URL            string
	Body           []byte // JSON, sent as it was submitted
	Priority       int
	Status         Status
	AssignedTo     string
	CreatedAt      time.Time
	StartedAt      time.Time
	CompletedAt    time.Time
	Result         *Result
	FailedAttempts int
	MaxAttempts    int
	ErrorMessage   string
	TimeoutSeconds int64 // 0 = no timeout
	// Attempt counts assignments and never goes down, unlike FailedAttempts,
	// which a retry from the dead letter queue resets.
	Attempt int64
}

// AttemptID names one assignment of a job.
type AttemptID struct {
	JobID   string
	Attempt int64
}

func (j *Job) AttemptID() AttemptID {
	return AttemptID{JobID: j.ID, Attempt: j.Attempt}
}

func New(url string, body []byte, priority int, maxAttempts int, timeoutSeconds int64) *Job {
	return &Job{
		ID:             "job-" + uuid.NewString(),
		URL:            url,
		Body:           body,
		Priority:       priority,
		Status:         StatusPending,
		CreatedAt:      time.Now(),
		MaxAttempts:    maxAttempts,
		TimeoutSeconds: timeoutSeconds,
	}
}

func (j *Job) Assign(workerID string) error {
	if j.Status != StatusPending {
		return fmt.Errorf("cannot assign job in status %s", j.Status)
	}
	j.Status = StatusAssigned
	j.AssignedTo = workerID
	j.Attempt++
	return nil
}

func (j *Job) Start(at time.Time) error {
	if j.Status != StatusAssigned {
		return fmt.Errorf("cannot start job in status %s", j.Status)
	}
	j.Status = StatusRunning
	j.StartedAt = at
	return nil
}

func (j *Job) Complete(result *Result, at time.Time) error {
	if j.Status != StatusRunning && j.Status != StatusAssigned {
		return fmt.Errorf("cannot complete job in status %s", j.Status)
	}
	j.Status = StatusCompleted
	j.CompletedAt = at
	j.Result = result
	return nil
}

func (j *Job) Fail(errMsg string, at time.Time) error {
	if j.Status != StatusAssigned && j.Status != StatusRunning {
		return fmt.Errorf("cannot fail job in status %s", j.Status)
	}
	j.FailedAttempts++
	j.ErrorMessage = errMsg
	j.CompletedAt = at

	if j.FailedAttempts >= j.MaxAttempts {
		j.Status = StatusFailed
		return nil
	}

	j.Status = StatusPending
	j.AssignedTo = ""
	j.StartedAt = time.Time{}
	return nil
}

// Cancel accepts a job that is already cancelled and changes nothing.
func (j *Job) Cancel(at time.Time) error {
	if j.Status == StatusCancelled {
		return nil
	}
	if j.Status == StatusCompleted || j.Status == StatusFailed {
		return fmt.Errorf("cannot cancel job in status %s", j.Status)
	}
	j.Status = StatusCancelled
	j.CompletedAt = at
	return nil
}

// EndedForGoodBy is false for a failed job, which can still be retried from the
// dead letter queue.
func (j *Job) EndedForGoodBy(at time.Time) bool {
	return (j.Status == StatusCompleted || j.Status == StatusCancelled) && !j.CompletedAt.After(at)
}

func (j *Job) IsTimeout() bool {
	if j.TimeoutSeconds == 0 {
		return false
	}

	if j.Status != StatusRunning {
		return false
	}

	if j.StartedAt.IsZero() {
		return false
	}

	elapsed := time.Since(j.StartedAt)
	timeout := time.Duration(j.TimeoutSeconds) * time.Second
	return elapsed > timeout
}

func (j *Job) TimeoutDuration() time.Duration {
	return time.Duration(j.TimeoutSeconds) * time.Second
}

// Clone copies the body and result too.
func (j *Job) Clone() *Job {
	c := *j
	c.Body = bytes.Clone(j.Body)
	if j.Result != nil {
		result := *j.Result
		c.Result = &result
	}
	return &c
}
