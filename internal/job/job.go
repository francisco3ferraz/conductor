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

type Job struct {
	ID             string
	URL            string
	Body           []byte // JSON, sent as it was submitted; nil once the job is completed or cancelled
	Priority       int
	Status         Status
	AssignedTo     string
	CreatedAt      time.Time
	DueAt          time.Time // a pending job is not assigned before this
	CompletedAt    time.Time
	Result         *Result
	FailedAttempts int
	MaxAttempts    int
	ErrorMessage   string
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

func New(url string, body []byte, priority int, maxAttempts int) *Job {
	now := time.Now()
	return &Job{
		ID:          "job-" + uuid.NewString(),
		URL:         url,
		Body:        body,
		Priority:    priority,
		Status:      StatusPending,
		CreatedAt:   now,
		DueAt:       now,
		MaxAttempts: maxAttempts,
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

func (j *Job) Complete(result *Result, at time.Time) error {
	if j.Status != StatusAssigned {
		return fmt.Errorf("cannot complete job in status %s", j.Status)
	}
	j.Status = StatusCompleted
	j.Body = nil
	j.CompletedAt = at
	j.Result = result
	j.ErrorMessage = ""
	return nil
}

// Fail ends an attempt. If the job has attempts left, it is due again at dueAt.
func (j *Job) Fail(errMsg string, at, dueAt time.Time) error {
	if j.Status != StatusAssigned {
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
	j.DueAt = dueAt
	return nil
}

// SetAside fails an unfinished job for good, whatever attempts it has left.
func (j *Job) SetAside(errMsg string, at time.Time) error {
	if j.Status != StatusPending && j.Status != StatusAssigned {
		return fmt.Errorf("cannot set aside job in status %s", j.Status)
	}
	j.Status = StatusFailed
	j.ErrorMessage = errMsg
	j.CompletedAt = at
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
	j.Body = nil
	j.CompletedAt = at
	return nil
}

// EndedForGoodBy is false for a failed job, which can still be retried from the
// dead letter queue.
func (j *Job) EndedForGoodBy(at time.Time) bool {
	return (j.Status == StatusCompleted || j.Status == StatusCancelled) && !j.CompletedAt.After(at)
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
