package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// Workers could not reach this master while it was not leading, so heartbeat
// times from an earlier term say nothing about whether they are alive.
func TestNewLeaderGivesWorkersAFullTimeout(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	t0 := time.Now()
	s.loads["worker-1"] = workerLoad{lastHeartbeat: t0.Add(-time.Hour), activeJobs: 7}

	s.takeLeadership(context.Background())

	s.removeSilentWorkers(t0)
	s.removeSilentWorkers(t0.Add(10*time.Second - time.Millisecond))
	assert.Len(t, fsm.ListWorkers(), 2, "still inside the 10s timeout")

	s.removeSilentWorkers(t0.Add(10 * time.Second))
	assert.Empty(t, fsm.ListWorkers())
}

func TestWorkersAreNotRemovedBeforeLeadershipIsTaken(t *testing.T) {
	s, fsm, _ := newLeaderScheduler(t)
	s.readyTerm.Store(s.raftNode.Term() - 1) // led before, and just won again
	t0 := time.Now()
	s.loads["worker-1"] = workerLoad{lastHeartbeat: t0.Add(-time.Hour)}

	s.removeSilentWorkers(t0)

	assert.Len(t, fsm.ListWorkers(), 2)
}
