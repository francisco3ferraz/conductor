package scheduler

import (
	"fmt"
	"slices"
	"strings"

	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/job"
)

// candidate is a worker with a free slot, and the load it last reported.
type candidate struct {
	*consensus.WorkerInfo
	activeJobs int
}

type policy interface {
	// selectWorker returns nil if there are no workers.
	selectWorker(j *job.Job, workers []*candidate) *candidate
	name() string
}

func newPolicy(name string) policy {
	switch name {
	case "round-robin":
		return &roundRobin{}
	case "least-loaded":
		return leastLoaded{}
	default:
		panic(fmt.Sprintf("unknown scheduling policy %q passed validation", name))
	}
}

// roundRobin takes workers in the order of their IDs. It remembers an ID and
// not a position, because full workers are missing from the list.
type roundRobin struct {
	lastID string
}

func (p *roundRobin) name() string { return "round-robin" }

func (p *roundRobin) selectWorker(_ *job.Job, workers []*candidate) *candidate {
	if len(workers) == 0 {
		return nil
	}

	slices.SortFunc(workers, func(a, b *candidate) int { return strings.Compare(a.ID, b.ID) })
	next := slices.IndexFunc(workers, func(w *candidate) bool { return w.ID > p.lastID })
	if next < 0 {
		next = 0
	}
	p.lastID = workers[next].ID
	return workers[next]
}

type leastLoaded struct{}

func (leastLoaded) name() string { return "least-loaded" }

func (leastLoaded) selectWorker(_ *job.Job, workers []*candidate) *candidate {
	if len(workers) == 0 {
		return nil
	}

	least := workers[0]
	for _, w := range workers[1:] {
		if w.activeJobs < least.activeJobs {
			least = w
		}
	}
	return least
}
