package scheduler

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/master"
	"github.com/francisco3ferraz/conductor/internal/worker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// The time to free a silent worker's jobs must not grow with how many it held.
func TestSilentWorkerJobsAreAllFreedTogether(t *testing.T) {
	s, fsm, first := newLeaderScheduler(t)
	s.cfg.Worker.HeartbeatTimeout = time.Second
	ids := []string{first}
	for range 3 {
		j := newJob(5)
		require.NoError(t, s.applier.SubmitJob(j))
		_, err := s.applier.AssignJob(j.ID, "worker-1")
		require.NoError(t, err)
		ids = append(ids, j.ID)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Start(ctx)

	// The 1s timeout runs from the first of the 1s checks, so removal is due
	// after 2-3s.
	require.Eventually(t, func() bool { return len(fsm.ListWorkers()) == 0 }, 5*time.Second, 20*time.Millisecond)
	for _, id := range ids {
		st, _ := status(t, fsm, id)
		assert.Equal(t, job.StatusPending, st)
	}
}

func TestHeartbeatKeepsWorkerRegistered(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	s.removeSilentWorkers(time.Now().Add(-9 * time.Second)) // starts both timeouts

	s.RecordWorkerHeartbeat("worker-1", 0, nil)
	s.removeSilentWorkers(time.Now().Add(2 * time.Second))

	workers := fsm.ListWorkers()
	require.Len(t, workers, 1)
	assert.Equal(t, "worker-1", workers[0].ID)
}

func TestHeartbeatNamesTheHeldAttemptsThatAreOver(t *testing.T) {
	s, _, id := newLeaderScheduler(t)
	reassign(t, s, id)
	earlier, current := &proto.JobAttempt{JobId: id, Attempt: 1}, &proto.JobAttempt{JobId: id, Attempt: 2}
	// Assigned by a newer leader this one has not heard from yet.
	newer, unknown := &proto.JobAttempt{JobId: id, Attempt: 3}, &proto.JobAttempt{JobId: "job-new", Attempt: 1}
	held := []*proto.JobAttempt{earlier, current, newer, unknown}

	assert.Equal(t, []*proto.JobAttempt{earlier}, s.RecordWorkerHeartbeat("worker-1", 4, held))

	require.NoError(t, s.applier.CancelJob(id))
	assert.Equal(t, []*proto.JobAttempt{earlier, current}, s.RecordWorkerHeartbeat("worker-1", 4, held))
}

// The leader removed worker-1 while it was paused. Once it resumes, the job it
// is still running, which would take its only slot for 10s, must be stopped.
func TestRemovedWorkerStopsItsOldAttempts(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	proto.RegisterMasterServiceServer(srv, master.NewServer(s.raftNode, fsm, s, s.cfg, insecure.NewCredentials(), zap.NewNop()))
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)
	client, err := worker.NewClient("worker-1", []string{l.Addr().String()}, "127.0.0.1:1", 1, zap.NewNop(), nil, func() (string, error) { return "unchecked", nil })
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	url, executor, requests := silentReceiver(t)
	queue := worker.NewJobQueue(executor, client, 1, zap.NewNop())
	queue.Start()
	t.Cleanup(queue.Stop)

	j := job.New(url, []byte("{}"), 5, 3)
	require.NoError(t, s.applier.SubmitJob(j))
	assigned, err := s.applier.AssignJob(j.ID, "worker-1")
	require.NoError(t, err)
	require.NoError(t, queue.Enqueue(assigned))
	<-requests
	require.NoError(t, s.applier.RemoveWorker("worker-1"))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go client.StartHeartbeat(ctx, 10*time.Millisecond, queue)

	require.Eventually(t, func() bool { return len(queue.Held()) == 0 }, 5*time.Second, time.Millisecond)
	_, err = fsm.Worker("worker-1")
	assert.NoError(t, err, "registered again")
	got, err := fsm.Job(j.ID)
	require.NoError(t, err)
	assert.Equal(t, job.StatusPending, got.Status)
	assert.Equal(t, 1, got.FailedAttempts, "only the removal counts as a failure")
	assert.Equal(t, "worker worker-1 failed", got.ErrorMessage)
}

func TestLeastLoadedWorkerWithAFreeSlotIsPicked(t *testing.T) {
	s, _, _ := newLeaderScheduler(t) // both workers have 10 slots
	require.NoError(t, s.RegisterWorker("worker-3", "127.0.0.1:1", 2))

	for _, tc := range []struct {
		loads [3]int
		want  string
	}{
		{[3]int{5, 4, 1}, "worker-3"},
		{[3]int{5, 4, 2}, "worker-2"}, // worker-3 has the lowest load but is full
		{[3]int{9, 10, 2}, "worker-1"},
	} {
		for i, load := range tc.loads {
			s.RecordWorkerHeartbeat(fmt.Sprintf("worker-%d", i+1), load, nil)
		}
		for range 20 { // the workers are listed in random order
			require.Equal(t, tc.want, s.leastLoadedWorker(nil).ID, "loads %v", tc.loads)
		}
	}

	s.RecordWorkerHeartbeat("worker-1", 10, nil)
	assert.Nil(t, s.leastLoadedWorker(nil), "every worker is full")
}

func TestWorkerLoadIsKnownOnlyToTheLeader(t *testing.T) {
	s, _, _ := newLeaderScheduler(t)
	before := time.Now()
	s.RecordWorkerHeartbeat("worker-1", 3, nil)
	after := time.Now()

	active, heartbeat, ok := s.WorkerLoad("worker-1")
	assert.True(t, ok)
	assert.Equal(t, 3, active)
	assert.False(t, heartbeat.Before(before) || heartbeat.After(after), "heartbeat %v outside [%v, %v]", heartbeat, before, after)

	require.NoError(t, s.raftNode.Shutdown())
	_, _, ok = s.WorkerLoad("worker-1")
	assert.False(t, ok)
}
