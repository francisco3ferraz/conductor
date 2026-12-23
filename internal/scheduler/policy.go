package scheduler

import (
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/storage"
)

// Worker is a registered worker with the load it last reported.
type Worker struct {
	*storage.WorkerInfo
	ActiveJobs int
}

type SchedulingPolicy interface {
	// SelectWorker returns nil if there are no workers.
	SelectWorker(job *job.Job, workers []*Worker) *Worker
	Name() string
}

type RoundRobinPolicy struct {
	lastWorkerIndex int
}

func NewRoundRobinPolicy() *RoundRobinPolicy {
	return &RoundRobinPolicy{lastWorkerIndex: -1}
}

func (p *RoundRobinPolicy) Name() string {
	return "round-robin"
}

func (p *RoundRobinPolicy) SelectWorker(j *job.Job, workers []*Worker) *Worker {
	if len(workers) == 0 {
		return nil
	}

	p.lastWorkerIndex = (p.lastWorkerIndex + 1) % len(workers)
	return workers[p.lastWorkerIndex]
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
