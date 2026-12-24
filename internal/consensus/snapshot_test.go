package consensus

import (
	"bytes"
	"compress/gzip"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSnapshotRestoresJobsAndWorkers(t *testing.T) {
	fsm := newFSM()
	at := time.Date(2026, 12, 20, 10, 30, 0, 0, time.UTC)
	registerWorker(t, fsm, "worker-2")
	assignedJob(t, fsm)
	exhaust(t, fsm, assignedJob(t, fsm))
	running := assignedJob(t, fsm)
	require.NoError(t, apply(t, fsm, commandStartJob, startJobPayload{JobID: running, Attempt: 1, WorkerID: "worker-1", StartedAt: at}))
	completed := assignedJob(t, fsm)
	require.NoError(t, apply(t, fsm, commandCompleteJob, completeJobPayload{JobID: completed, Attempt: 1, WorkerID: "worker-1", Result: &job.Result{Success: true, StatusCode: 200, DurationMs: 1000}, At: at}))

	snapshot, err := fsm.Snapshot()
	require.NoError(t, err)
	sink := &mockSnapshotSink{buf: &bytes.Buffer{}}
	require.NoError(t, snapshot.Persist(sink))
	restored := newFSM()
	require.NoError(t, restored.Restore(&mockReadCloser{Reader: bytes.NewReader(sink.buf.Bytes())}))

	require.Len(t, restored.ListJobs(), 4)
	require.Len(t, restored.ListWorkers(), 2)
	require.Len(t, restored.ListDLQJobs(), 1)
	assert.ElementsMatch(t, fsm.ListJobs(), restored.ListJobs())
	assert.ElementsMatch(t, fsm.ListWorkers(), restored.ListWorkers())
	assert.Equal(t, fsm.ListDLQJobs(), restored.ListDLQJobs())
}

func TestRestoreRejectsUncompressedSnapshot(t *testing.T) {
	fsm := newFSM()
	id := assignedJob(t, fsm)

	assert.ErrorIs(t, fsm.Restore(&mockReadCloser{Reader: bytes.NewReader([]byte(`{"jobs":{},"workers":{}}`))}), gzip.ErrHeader)

	_, err := fsm.Job(id)
	assert.NoError(t, err, "the state must be left as it was")
}

type mockSnapshotSink struct {
	buf    *bytes.Buffer
	closed bool
}

func (m *mockSnapshotSink) Write(p []byte) (n int, err error) {
	return m.buf.Write(p)
}

func (m *mockSnapshotSink) Close() error {
	m.closed = true
	return nil
}

func (m *mockSnapshotSink) ID() string {
	return "test-snapshot"
}

func (m *mockSnapshotSink) Cancel() error {
	m.buf.Reset()
	return nil
}

type mockReadCloser struct {
	*bytes.Reader
}

func (m *mockReadCloser) Close() error {
	return nil
}
