package storage

import (
	"errors"
)

var ErrNotFound = errors.New("not found")

// WorkerInfo is a registered worker as replicated by Raft. It is never
// changed in place: a worker that registers again gets a new one.
type WorkerInfo struct {
	ID                string
	Address           string
	MaxConcurrentJobs int
}
