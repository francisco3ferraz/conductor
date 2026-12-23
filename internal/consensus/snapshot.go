package consensus

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"maps"

	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/storage"
	"github.com/hashicorp/raft"
	"go.uber.org/zap"
)

type FSMSnapshot struct {
	jobs            map[string]*job.Job
	workers         map[string]*storage.WorkerInfo
	deadLetterQueue map[string]*job.Job
	leader          SetLeaderPayload
}

func (s *FSMSnapshot) Persist(sink raft.SnapshotSink) error {
	err := func() error {
		gzWriter := gzip.NewWriter(sink)
		defer gzWriter.Close()

		data := map[string]interface{}{
			"jobs":              s.jobs,
			"workers":           s.workers,
			"dead_letter_queue": s.deadLetterQueue,
			"leader":            s.leader,
		}

		encoder := json.NewEncoder(gzWriter)
		if err := encoder.Encode(data); err != nil {
			return err
		}

		// The gzip trailer must reach the sink before the sink closes.
		if err := gzWriter.Close(); err != nil {
			return err
		}

		return sink.Close()
	}()

	if err != nil {
		sink.Cancel()
	}

	return err
}

func (s *FSMSnapshot) Release() {}

// CreateSnapshot copies the state, because Raft persists the snapshot while
// Apply goes on changing the original.
func (f *FSM) CreateSnapshot() (*FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()

	jobs := make(map[string]*job.Job)
	for k, v := range f.jobs {
		jobs[k] = v.Clone()
	}

	dlq := make(map[string]*job.Job)
	for k, v := range f.deadLetterQueue {
		dlq[k] = v.Clone()
	}

	return &FSMSnapshot{
		jobs:            jobs,
		workers:         maps.Clone(f.workers),
		deadLetterQueue: dlq,
		leader:          f.leader,
	}, nil
}

func (f *FSM) RestoreFromSnapshot(rc io.ReadCloser) error {
	defer rc.Close()

	data, err := io.ReadAll(rc)
	if err != nil {
		return err
	}

	var snapshot struct {
		Jobs            map[string]*job.Job            `json:"jobs"`
		Workers         map[string]*storage.WorkerInfo `json:"workers"`
		DeadLetterQueue map[string]*job.Job            `json:"dead_letter_queue"`
		Leader          SetLeaderPayload               `json:"leader"`
	}

	gzReader, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		f.logger.Warn("Failed to create gzip reader, trying uncompressed restore", zap.Error(err))

		if err := json.Unmarshal(data, &snapshot); err != nil {
			return err
		}

		f.mu.Lock()
		defer f.mu.Unlock()

		dlq, err := dlqOf(snapshot.Jobs, snapshot.DeadLetterQueue)
		if err != nil {
			return err
		}
		f.jobs = snapshot.Jobs
		f.workers = snapshot.Workers
		f.leader = snapshot.Leader
		f.deadLetterQueue = dlq

		f.logger.Info("Restored from uncompressed snapshot",
			zap.Int("jobs", len(f.jobs)),
			zap.Int("workers", len(f.workers)),
			zap.Int("dlq_jobs", len(f.deadLetterQueue)))

		return nil
	}
	defer gzReader.Close()

	if err := json.NewDecoder(gzReader).Decode(&snapshot); err != nil {
		return err
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	dlq, err := dlqOf(snapshot.Jobs, snapshot.DeadLetterQueue)
	if err != nil {
		return err
	}
	f.jobs = snapshot.Jobs
	f.workers = snapshot.Workers
	f.leader = snapshot.Leader
	f.deadLetterQueue = dlq

	f.logger.Info("Restored from compressed snapshot",
		zap.Int("jobs", len(f.jobs)),
		zap.Int("workers", len(f.workers)),
		zap.Int("dlq_jobs", len(f.deadLetterQueue)))

	return nil
}

// dlqOf rebuilds the dead letter queue from a snapshot so each entry is the
// job in jobs, not a separate copy: retrying from the DLQ must change the job.
func dlqOf(jobs, snapshotDLQ map[string]*job.Job) (map[string]*job.Job, error) {
	dlq := make(map[string]*job.Job, len(snapshotDLQ))
	for id := range snapshotDLQ {
		j, ok := jobs[id]
		if !ok {
			return nil, fmt.Errorf("snapshot DLQ holds job %s that is not in the job map", id)
		}
		dlq[id] = j
	}
	return dlq, nil
}
