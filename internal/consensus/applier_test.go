package consensus

import (
	"net"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// newSingleNode starts a one-node Raft cluster, which elects itself leader.
func newSingleNode(t *testing.T) (*FSM, *Applier) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())

	fsm := newFSM()
	node, err := NewRaftNode(&Config{
		NodeID:            "node-1",
		BindAddr:          addr,
		AdvertiseAddr:     addr,
		DataDir:           t.TempDir(),
		Bootstrap:         true,
		HeartbeatTimeout:  500 * time.Millisecond,
		ElectionTimeout:   time.Second,
		SnapshotInterval:  time.Hour,
		SnapshotThreshold: 1000,
	}, fsm, zap.NewNop())
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Shutdown() })
	require.NoError(t, node.WaitForLeader(5*time.Second))
	return fsm, NewApplier(node, time.Second)
}

// Holding the FSM's lock stops Raft halfway through a write, as a hung disk would.
func TestWritesAndReadsGiveUpWhenRaftHangs(t *testing.T) {
	fsm, apply := newSingleNode(t)
	fsm.mu.Lock()
	giveUp := time.AfterFunc(10*time.Second, fsm.mu.Unlock)

	start := time.Now()
	err := apply.CancelJob("job-1")
	assert.ErrorContains(t, err, "timed out waiting for Raft")
	assert.NotErrorIs(t, err, ErrRejected)
	assert.ErrorContains(t, apply.raft.Barrier(time.Second), "timed out waiting for Raft")

	assert.InDelta(t, 2, time.Since(start).Seconds(), 1, "two waits of 1s")
	if giveUp.Stop() {
		fsm.mu.Unlock()
	}
	assert.NoError(t, apply.raft.Barrier(5*time.Second), "Raft goes on once the hang is over")
}

func TestApplyReturnsStateMachineRejection(t *testing.T) {
	fsm, apply := newSingleNode(t)

	err := apply.CompleteJob(job.AttemptID{JobID: "job-missing", Attempt: 1}, "worker-1", &job.Result{Success: true})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "job not found: job-missing")

	require.NoError(t, apply.RegisterWorker(&WorkerInfo{ID: "worker-1"}))
	require.NoError(t, apply.RegisterWorker(&WorkerInfo{ID: "worker-2"}))
	j := job.New("https://receiver.test/hook", []byte("{}"), 5, 3)
	require.NoError(t, apply.SubmitJob(j))
	assigned, err := apply.AssignJob(j.ID, "worker-1")
	require.NoError(t, err)
	assert.Equal(t, job.AttemptID{JobID: j.ID, Attempt: 1}, assigned.AttemptID())

	_, err = apply.AssignJob(j.ID, "worker-2")
	require.Error(t, err, "a job that is already assigned cannot be assigned again")
	assert.Contains(t, err.Error(), "cannot assign job in status assigned")

	got, err := fsm.Job(j.ID)
	require.NoError(t, err)
	assert.Equal(t, "worker-1", got.AssignedTo)
}
