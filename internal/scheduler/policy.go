package scheduler

import (
	"slices"
	"strings"

	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/job"
)

// Worker is a registered worker with the load it last reported.
type Worker struct {
	*consensus.WorkerInfo
	ActiveJobs int
}

type SchedulingPolicy interface {
	// SelectWorker returns nil if there are no workers.
	SelectWorker(job *job.Job, workers []*Worker) *Worker
	Name() string
}

// RoundRobinPolicy takes workers in the order of their IDs. It remembers an ID
// and not a position, because full workers are missing from the list.
type RoundRobinPolicy struct {
	lastID string
}

func NewRoundRobinPolicy() *RoundRobinPolicy {
	return &RoundRobinPolicy{}
}

func (p *RoundRobinPolicy) Name() string {
	return "round-robin"
}

func (p *RoundRobinPolicy) SelectWorker(j *job.Job, workers []*Worker) *Worker {
	if len(workers) == 0 {
		return nil
	}

	slices.SortFunc(workers, func(a, b *Worker) int { return strings.Compare(a.ID, b.ID) })
	next := slices.IndexFunc(workers, func(w *Worker) bool { return w.ID > p.lastID })
	if next < 0 {
		next = 0
	}
	p.lastID = workers[next].ID
	return workers[next]
}

type LeastLoadedPolicy struct{}

func NewLeastLoadedPolicy() *LeastLoadedPolicy {
	return &LeastLoadedPolicy{}
}

func (p *LeastLoadedPolicy) Name() string {
	return "least-loaded"
}

func (p *LeastLoadedPolicy) SelectWorker(j *job.Job, workers []*Worker) *Worker {
	if len(workers) == 0 {
		return nil
	}

	minWorker := workers[0]
	for _, w := range workers[1:] {
		if w.ActiveJobs < minWorker.ActiveJobs {
			minWorker = w
		}
	}

	return minWorker
}
