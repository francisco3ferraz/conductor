package scheduler

import (
	"container/heap"

	"github.com/francisco3ferraz/conductor/internal/job"
)

// jobHeap puts the highest priority first, and the oldest job among equals. It
// implements heap.Interface.
type jobHeap []*job.Job

func (h jobHeap) Len() int { return len(h) }

func (h jobHeap) Less(i, j int) bool {
	if h[i].Priority != h[j].Priority {
		return h[i].Priority > h[j].Priority
	}
	return h[i].CreatedAt.Before(h[j].CreatedAt)
}

func (h jobHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
}

func (h *jobHeap) Push(x any) {
	*h = append(*h, x.(*job.Job))
}

func (h *jobHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil // the array outlives this pop and would keep the job alive
	*h = old[0 : n-1]
	return item
}

// jobQueue is ready to use as its zero value.
type jobQueue struct {
	heap jobHeap
}

func (q *jobQueue) enqueue(j *job.Job) {
	heap.Push(&q.heap, j)
}

// dequeue panics if the queue is empty.
func (q *jobQueue) dequeue() *job.Job {
	return heap.Pop(&q.heap).(*job.Job)
}

func (q *jobQueue) size() int {
	return q.heap.Len()
}
