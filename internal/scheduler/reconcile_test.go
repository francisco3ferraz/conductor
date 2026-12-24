package scheduler

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/metrics"
	"github.com/francisco3ferraz/conductor/internal/security"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc/credentials/insecure"
)

// testAuth signs the scheduler's calls and checks them in serveWorker.
var testAuth = security.NewAuthManager(&security.JWTConfig{SecretKey: "test-secret"}, zap.NewNop())

// newLeaderScheduler returns a scheduler on a one-node Raft cluster that has
// elected itself leader, with a job assigned to worker-1.
func newLeaderScheduler(t *testing.T) (*Scheduler, *consensus.FSM, string) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())

	m := metrics.New(prometheus.NewRegistry(), "test")
	fsm := consensus.NewFSM(m, zap.NewNop())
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

	cfg := testConfig()
	cfg.Cluster.BindAddr = addr
	cfg.Raft.ApplyTimeout = time.Second
	cfg.Scheduler.AssignmentTimeout = 5 * time.Second
	cfg.Worker.HeartbeatInterval = 3 * time.Second // grace = 5s + 2*3s = 11s
	s := New(node, fsm, cfg, insecure.NewCredentials(), testAuth, m, zap.NewNop())
	s.takeLeadership(context.Background())

	for _, id := range []string{"worker-1", "worker-2"} {
		require.NoError(t, s.applier.RegisterWorker(&consensus.WorkerInfo{ID: id, Address: "127.0.0.1:1", MaxConcurrentJobs: 10}))
	}
	j := newJob(5)
	require.NoError(t, s.applier.SubmitJob(j))
	_, err = s.applier.AssignJob(j.ID, "worker-1")
	require.NoError(t, err)
	return s, fsm, j.ID
}

// attempts lists one attempt of a job, as a heartbeat does.
func attempts(id string, attempt int64) []*proto.JobAttempt {
	return []*proto.JobAttempt{{JobId: id, Attempt: attempt}}
}

// reassign takes attempt 1 of a job back and gives worker-1 the job again.
func reassign(t *testing.T, s *Scheduler, id string) {
	t.Helper()
	require.NoError(t, s.applier.UnassignJob(job.AttemptID{JobID: id, Attempt: 1}))
	_, err := s.applier.AssignJob(id, "worker-1")
	require.NoError(t, err)
}

func status(t *testing.T, fsm *consensus.FSM, id string) (job.Status, string) {
	t.Helper()
	j, err := fsm.Job(id)
	require.NoError(t, err)
	return j.Status, j.AssignedTo
}

func TestReconcileFailsAttemptMissingForGracePeriod(t *testing.T) {
	s, fsm, id := newLeaderScheduler(t)
	t0 := time.Now()

	s.reconcileAssignments("worker-1", nil, t0)
	s.reconcileAssignments("worker-1", nil, t0.Add(11*time.Second-time.Millisecond))
	st, worker := status(t, fsm, id)
	assert.Equal(t, job.StatusAssigned, st, "still inside the 11s grace period")
	assert.Equal(t, "worker-1", worker)

	s.reconcileAssignments("worker-1", nil, t0.Add(11*time.Second))
	j, err := fsm.Job(id)
	require.NoError(t, err)
	assert.Equal(t, job.StatusPending, j.Status)
	assert.Equal(t, "", j.AssignedTo)
	assert.Equal(t, 1, j.FailedAttempts)
	assert.Equal(t, "worker worker-1 does not hold the job", j.ErrorMessage)
}

// The job kills its worker, which restarts within the heartbeat timeout every
// time, so the leader never removes it.
func TestJobThatKeepsKillingItsWorkerIsDeadLettered(t *testing.T) {
	s, fsm, id := newLeaderScheduler(t)
	at := time.Now()

	for attempt := range 3 {
		if attempt > 0 {
			_, err := s.applier.AssignJob(id, "worker-1")
			require.NoError(t, err)
		}
		s.reconcileAssignments("worker-1", nil, at)
		at = at.Add(11 * time.Second)
		s.reconcileAssignments("worker-1", nil, at)
	}

	st, _ := status(t, fsm, id)
	assert.Equal(t, job.StatusFailed, st)
	assert.Len(t, fsm.ListDLQJobs(), 1)
}

func TestReconcileKeepsJobTheWorkerHolds(t *testing.T) {
	s, fsm, id := newLeaderScheduler(t)
	t0 := time.Now()

	s.reconcileAssignments("worker-1", attempts(id, 1), t0)
	s.reconcileAssignments("worker-1", attempts(id, 1), t0.Add(time.Hour))

	st, worker := status(t, fsm, id)
	assert.Equal(t, job.StatusAssigned, st)
	assert.Equal(t, "worker-1", worker)
}

// A heartbeat built just before the push arrived misses the job; the next
// one lists it, which must restart the clock.
func TestReconcileRestartsClockWhenJobShowsUp(t *testing.T) {
	s, fsm, id := newLeaderScheduler(t)
	t0 := time.Now()

	s.reconcileAssignments("worker-1", nil, t0)
	s.reconcileAssignments("worker-1", attempts(id, 1), t0.Add(3*time.Second))
	s.reconcileAssignments("worker-1", nil, t0.Add(6*time.Second))
	s.reconcileAssignments("worker-1", nil, t0.Add(12*time.Second))

	st, _ := status(t, fsm, id)
	assert.Equal(t, job.StatusAssigned, st, "missing only since 6s, under the 11s grace period")
}

// The worker still holds attempt 1 but never received attempt 2, so attempt 2
// is lost. Its clock starts when it was first missing, not when attempt 1 was.
func TestHoldingAnEarlierAttemptIsNotHoldingTheCurrentOne(t *testing.T) {
	s, fsm, id := newLeaderScheduler(t)
	t0 := time.Now()
	s.reconcileAssignments("worker-1", nil, t0)
	reassign(t, s, id)

	s.reconcileAssignments("worker-1", attempts(id, 1), t0.Add(10*time.Second))
	s.reconcileAssignments("worker-1", attempts(id, 1), t0.Add(21*time.Second-time.Millisecond))
	st, _ := status(t, fsm, id)
	assert.Equal(t, job.StatusAssigned, st, "attempt 2 is still inside the 11s grace period")

	s.reconcileAssignments("worker-1", attempts(id, 1), t0.Add(21*time.Second))
	st, _ = status(t, fsm, id)
	assert.Equal(t, job.StatusPending, st)
}

func TestReconcileIgnoresOtherWorkersJobs(t *testing.T) {
	s, fsm, id := newLeaderScheduler(t)
	t0 := time.Now()

	s.reconcileAssignments("worker-2", nil, t0)
	s.reconcileAssignments("worker-2", nil, t0.Add(time.Hour))

	st, worker := status(t, fsm, id)
	assert.Equal(t, job.StatusAssigned, st)
	assert.Equal(t, "worker-1", worker)
}
