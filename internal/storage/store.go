package storage

import (
	"errors"
)

// ErrNotFound is returned when a resource is not found
var ErrNotFound = errors.New("not found")

// WorkerInfo holds information about a registered worker.
//
// ARCHITECTURAL NOTE: This struct is duplicated in worker.WorkerInfo with slight
// differences. This is intentional for layer separation:
//
//   - storage.WorkerInfo: the form kept in the Raft FSM and its JSON snapshots,
//     with an int64 timestamp.
//
//   - worker.WorkerInfo: In-memory representation with time.Time for fast time-based
//     operations in scheduling and health monitoring.
//
// Conversion is handled via worker.WorkerInfo.ToStorageWorkerInfo() method.
type WorkerInfo struct {
	ID                string
	Address           string
	MaxConcurrentJobs int
	ActiveJobs        int
	LastHeartbeat     int64 // Unix timestamp
	Status            string
}

// Clone creates a deep copy of WorkerInfo for snapshot purposes
func (w *WorkerInfo) Clone() *WorkerInfo {
	if w == nil {
		return nil
	}
	return &WorkerInfo{
		ID:                w.ID,
		Address:           w.Address,
		MaxConcurrentJobs: w.MaxConcurrentJobs,
		ActiveJobs:        w.ActiveJobs,
		LastHeartbeat:     w.LastHeartbeat,
		Status:            w.Status,
	}
}
