package scheduler

import (
	"container/heap"

	"github.com/francisco3ferraz/conductor/internal/job"
)

// JobHeap puts the highest priority first, and the oldest job among equals. It
// implements heap.Interface.
type JobHeap []*job.Job

func (h JobHeap) Len() int { return len(h) }

func (h JobHeap) Less(i, j int) bool {
	if h[i].Priority != h[j].Priority {
		return h[i].Priority > h[j].Priority
	}
	return h[i].CreatedAt.Before(h[j].CreatedAt)
}

func (h JobHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
}

func (h *JobHeap) Push(x interface{}) {
	*h = append(*h, x.(*job.Job))
}

func (h *JobHeap) Pop() interface{} {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil // the array outlives this pop and would keep the job alive
	*h = old[0 : n-1]
	return item
}

type JobQueue struct {
	heap JobHeap
}

func NewJobQueue() *JobQueue {
	q := &JobQueue{
		heap: make(JobHeap, 0),
	}
	heap.Init(&q.heap)
	return q
}

func (q *JobQueue) Enqueue(j *job.Job) {
	heap.Push(&q.heap, j)
}

// Dequeue returns nil if the queue is empty.
func (q *JobQueue) Dequeue() *job.Job {
	if q.heap.Len() == 0 {
		return nil
	}
	return heap.Pop(&q.heap).(*job.Job)
}

func (q *JobQueue) Size() int {
	return q.heap.Len()
}

func (q *JobQueue) IsEmpty() bool {
	return q.heap.Len() == 0
}
