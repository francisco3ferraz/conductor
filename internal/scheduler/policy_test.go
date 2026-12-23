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
	queue := NewJobQueue()

	lowPriorityJob := job.New(job.TypeImageProcessing, []byte("low"), 1, 3, 0, "test-node")
	mediumPriorityJob := job.New(job.TypeWebScraping, []byte("medium"), 5, 3, 0, "test-node")
	highPriorityJob := job.New(job.TypeDataAnalysis, []byte("high"), 10, 3, 0, "test-node")

	queue.Enqueue(mediumPriorityJob)
	queue.Enqueue(lowPriorityJob)
	queue.Enqueue(highPriorityJob)

	j1 := queue.Dequeue()
	require.NotNil(t, j1)
	assert.Equal(t, 10, j1.Priority, "Should dequeue highest priority first")

	j2 := queue.Dequeue()
	require.NotNil(t, j2)
	assert.Equal(t, 5, j2.Priority, "Should dequeue medium priority second")

	j3 := queue.Dequeue()
	require.NotNil(t, j3)
	assert.Equal(t, 1, j3.Priority, "Should dequeue lowest priority last")
}

func TestJobQueue_SamePriority_FIFO(t *testing.T) {
	queue := NewJobQueue()

	time.Sleep(1 * time.Millisecond)
	job1 := job.New(job.TypeImageProcessing, []byte("first"), 5, 3, 0, "test-node")

	time.Sleep(1 * time.Millisecond)
	job2 := job.New(job.TypeImageProcessing, []byte("second"), 5, 3, 0, "test-node")

	time.Sleep(1 * time.Millisecond)
	job3 := job.New(job.TypeImageProcessing, []byte("third"), 5, 3, 0, "test-node")

	queue.Enqueue(job1)
	queue.Enqueue(job2)
	queue.Enqueue(job3)

	assert.Equal(t, job1.ID, queue.Dequeue().ID)
	assert.Equal(t, job2.ID, queue.Dequeue().ID)
	assert.Equal(t, job3.ID, queue.Dequeue().ID)
}

func testWorker(id string, activeJobs int) *Worker {
	return &Worker{WorkerInfo: &consensus.WorkerInfo{ID: id, MaxConcurrentJobs: 10}, ActiveJobs: activeJobs}
}

func TestRoundRobinPolicy(t *testing.T) {
	policy := NewRoundRobinPolicy()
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
		var workers []*Worker
		for _, id := range call.available {
			workers = append(workers, testWorker(id, 0))
		}
		assert.Equal(t, call.want, policy.SelectWorker(j, workers).ID, "call %d", i+1)
	}
}

func TestLeastLoadedPolicy(t *testing.T) {
	policy := NewLeastLoadedPolicy()

	workers := []*Worker{testWorker("worker-1", 5), testWorker("worker-2", 2), testWorker("worker-3", 8)}

	j := job.New(job.TypeImageProcessing, []byte("test"), 5, 3, 0, "test-node")

	selected := policy.SelectWorker(j, workers)
	assert.Equal(t, "worker-2", selected.ID, "Should select least loaded worker")
}

func TestSchedulingPolicy_EmptyWorkers(t *testing.T) {
	policies := []SchedulingPolicy{
		NewRoundRobinPolicy(),
		NewLeastLoadedPolicy(),
	}

	j := job.New(job.TypeImageProcessing, []byte("test"), 5, 3, 0, "test-node")
	emptyWorkers := []*Worker{}

	for _, policy := range policies {
		selected := policy.SelectWorker(j, emptyWorkers)
		assert.Nil(t, selected, "All policies should return nil for empty worker list")
	}
}
