package scheduler

import (
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestJobQueue_PriorityOrdering(t *testing.T) {
	queue := &jobQueue{}

	lowPriorityJob := job.New(job.TypeImageProcessing, []byte("low"), 1, 3, 0, "test-node")
	mediumPriorityJob := job.New(job.TypeWebScraping, []byte("medium"), 5, 3, 0, "test-node")
	highPriorityJob := job.New(job.TypeDataAnalysis, []byte("high"), 10, 3, 0, "test-node")

	queue.enqueue(mediumPriorityJob)
	queue.enqueue(lowPriorityJob)
	queue.enqueue(highPriorityJob)

	j1 := queue.dequeue()
	require.NotNil(t, j1)
	assert.Equal(t, 10, j1.Priority, "Should dequeue highest priority first")

	j2 := queue.dequeue()
	require.NotNil(t, j2)
	assert.Equal(t, 5, j2.Priority, "Should dequeue medium priority second")

	j3 := queue.dequeue()
	require.NotNil(t, j3)
	assert.Equal(t, 1, j3.Priority, "Should dequeue lowest priority last")
}

func TestJobQueue_SamePriority_FIFO(t *testing.T) {
	queue := &jobQueue{}

	time.Sleep(1 * time.Millisecond)
	job1 := job.New(job.TypeImageProcessing, []byte("first"), 5, 3, 0, "test-node")

	time.Sleep(1 * time.Millisecond)
	job2 := job.New(job.TypeImageProcessing, []byte("second"), 5, 3, 0, "test-node")

	time.Sleep(1 * time.Millisecond)
	job3 := job.New(job.TypeImageProcessing, []byte("third"), 5, 3, 0, "test-node")

	queue.enqueue(job1)
	queue.enqueue(job2)
	queue.enqueue(job3)

	assert.Equal(t, job1.ID, queue.dequeue().ID)
	assert.Equal(t, job2.ID, queue.dequeue().ID)
	assert.Equal(t, job3.ID, queue.dequeue().ID)
}

func testWorker(id string, activeJobs int) *candidate {
	return &candidate{WorkerInfo: &consensus.WorkerInfo{ID: id, MaxConcurrentJobs: 10}, activeJobs: activeJobs}
}

func TestRoundRobinPolicy(t *testing.T) {
	policy := newPolicy("round-robin")
	j := job.New(job.TypeImageProcessing, []byte("test"), 5, 3, 0, "test-node")

	// The workers come in random order, and a full one is not among them.
	for i, call := range []struct {
		available []string
		want      string
	}{
		{[]string{"worker-2", "worker-3", "worker-1"}, "worker-1"},
		{[]string{"worker-3", "worker-1", "worker-2"}, "worker-2"},
		{[]string{"worker-2", "worker-1", "worker-3"}, "worker-3"},
		{[]string{"worker-3", "worker-2", "worker-1"}, "worker-1"},
		{[]string{"worker-3", "worker-2"}, "worker-2"},
		{[]string{"worker-1", "worker-3", "worker-2"}, "worker-3"},
		{[]string{"worker-3", "worker-2"}, "worker-2"},
	} {
		var workers []*candidate
		for _, id := range call.available {
			workers = append(workers, testWorker(id, 0))
		}
		assert.Equal(t, call.want, policy.selectWorker(j, workers).ID, "call %d", i+1)
	}
}

func TestLeastLoadedPolicy(t *testing.T) {
	policy := newPolicy("least-loaded")

	workers := []*candidate{testWorker("worker-1", 5), testWorker("worker-2", 2), testWorker("worker-3", 8)}

	j := job.New(job.TypeImageProcessing, []byte("test"), 5, 3, 0, "test-node")

	selected := policy.selectWorker(j, workers)
	assert.Equal(t, "worker-2", selected.ID, "Should select least loaded worker")
}

func TestSchedulingPolicy_EmptyWorkers(t *testing.T) {
	policies := []policy{newPolicy("round-robin"), newPolicy("least-loaded")}

	j := job.New(job.TypeImageProcessing, []byte("test"), 5, 3, 0, "test-node")
	emptyWorkers := []*candidate{}

	for _, policy := range policies {
		selected := policy.selectWorker(j, emptyWorkers)
		assert.Nil(t, selected, "All policies should return nil for empty worker list")
	}
}
