package consensus_test

import (
	"net"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// newSingleNode starts a one-node Raft cluster, which elects itself leader.
func newSingleNode(t *testing.T) (*consensus.FSM, *consensus.ApplyCommand) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())

	fsm := newFSM()
	node, err := consensus.NewRaftNode(&consensus.Config{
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
	return fsm, consensus.NewApplyCommand(node, time.Second)
}

func TestApplyReturnsStateMachineRejection(t *testing.T) {
	fsm, apply := newSingleNode(t)

	err := apply.CompleteJob(job.AttemptID{JobID: "job-missing", Attempt: 1}, "worker-1", &job.Result{Success: true})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "job not found: job-missing")

	require.NoError(t, apply.RegisterWorker(&storage.WorkerInfo{ID: "worker-1"}))
	require.NoError(t, apply.RegisterWorker(&storage.WorkerInfo{ID: "worker-2"}))
	j := job.New(job.TypeImageProcessing, []byte("x"), 5, 3, 0, "node-1")
	require.NoError(t, apply.SubmitJob(j))
	assigned, err := apply.AssignJob(j.ID, "worker-1")
	require.NoError(t, err)
	assert.Equal(t, job.AttemptID{JobID: j.ID, Attempt: 1}, assigned.AttemptID())

	_, err = apply.AssignJob(j.ID, "worker-2")
	require.Error(t, err, "a job that is already assigned cannot be assigned again")
	assert.Contains(t, err.Error(), "cannot assign job in status assigned")

	got, err := fsm.GetJob(j.ID)
	require.NoError(t, err)
	assert.Equal(t, "worker-1", got.AssignedTo)
}
