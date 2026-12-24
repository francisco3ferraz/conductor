package scheduler

import (
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newJob(priority int) *job.Job {
	return job.New("https://receiver.test/hook", []byte("{}"), priority, 3)
}

func TestJobQueue_PriorityOrdering(t *testing.T) {
	queue := &jobQueue{}

	lowPriorityJob := newJob(1)
	mediumPriorityJob := newJob(5)
	highPriorityJob := newJob(10)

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
	job1 := newJob(5)

	time.Sleep(1 * time.Millisecond)
	job2 := newJob(5)

	time.Sleep(1 * time.Millisecond)
	job3 := newJob(5)

	queue.enqueue(job1)
	queue.enqueue(job2)
	queue.enqueue(job3)

	assert.Equal(t, job1.ID, queue.dequeue().ID)
	assert.Equal(t, job2.ID, queue.dequeue().ID)
	assert.Equal(t, job3.ID, queue.dequeue().ID)
}
