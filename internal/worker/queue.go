// Package worker runs the jobs the leader pushes to it and reports the results.
package worker

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/job"
	"go.uber.org/zap"
)

type ResultReporter interface {
	ReportResult(ctx context.Context, id job.AttemptID, result *job.Result) error
}

type queuedJob struct {
	job *job.Job
	ctx context.Context
}

// jobHeap puts the highest priority first, and the oldest job among equals. It
// implements heap.Interface.
type jobHeap []*queuedJob

func (h jobHeap) Len() int { return len(h) }

func (h jobHeap) Less(i, j int) bool {
	if h[i].job.Priority != h[j].job.Priority {
		return h[i].job.Priority > h[j].job.Priority
	}
	return h[i].job.CreatedAt.Before(h[j].job.CreatedAt)
}

func (h jobHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
}

func (h *jobHeap) Push(x any) {
	*h = append(*h, x.(*queuedJob))
}

func (h *jobHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil // the array outlives this pop and would keep the job alive
	*h = old[0 : n-1]
	return item
}

// execution is an attempt that has started.
type execution struct {
	cancel  context.CancelFunc
	stopped chan struct{} // closed once the executor has returned
}

type JobQueue struct {
	queue    jobHeap
	held     map[job.AttemptID]struct{}   // from enqueue until the result is delivered
	running  map[job.AttemptID]*execution // the held attempts that have started executing
	stopping bool                         // no new jobs are taken
	mu       sync.Mutex
	wake     *sync.Cond // a job was queued, or stopping was set
	executor *Executor
	reporter ResultReporter
	logger   *zap.Logger
	wg       sync.WaitGroup
	workers  int // how many jobs run at once

	jobsCtx       context.Context // ends every job
	cancelJobs    context.CancelFunc
	reportsCtx    context.Context // ends the delivery of results
	cancelReports context.CancelFunc
}

func NewJobQueue(executor *Executor, reporter ResultReporter, concurrency int, logger *zap.Logger) *JobQueue {
	jq := &JobQueue{
		held:     make(map[job.AttemptID]struct{}),
		running:  make(map[job.AttemptID]*execution),
		executor: executor,
		reporter: reporter,
		logger:   logger,
		workers:  concurrency,
	}
	jq.wake = sync.NewCond(&jq.mu)
	jq.jobsCtx, jq.cancelJobs = context.WithCancel(context.Background())
	jq.reportsCtx, jq.cancelReports = context.WithCancel(context.Background())
	return jq
}

func (jq *JobQueue) Start() {
	jq.logger.Info("Starting job queue workers", zap.Int("concurrency", jq.workers))
	for i := range jq.workers {
		jq.wg.Add(1)
		go jq.worker(i)
	}
}

// StopAccepting makes Enqueue refuse every job from now on. The held ones go on.
func (jq *JobQueue) StopAccepting() {
	// Under the lock, or a worker between its check of stopping and its wait
	// would miss the wake-up and never return.
	jq.mu.Lock()
	defer jq.mu.Unlock()
	jq.stopping = true
	jq.wake.Broadcast()
}

// Shutdown stops accepting jobs and waits until the held ones have finished and
// delivered their results. When ctx ends it cancels those left, and gives them
// attemptTimeout to report that, so the leader can retry them at once.
func (jq *JobQueue) Shutdown(ctx context.Context) {
	jq.StopAccepting()
	delivered := make(chan struct{})
	go func() {
		jq.wg.Wait()
		close(delivered)
	}()

	select {
	case <-delivered:
	case <-ctx.Done():
		jq.logger.Warn("Cancelling the jobs that did not finish in time", zap.Int("count", len(jq.Held())))
		jq.cancelJobs()
		select {
		case <-delivered:
		case <-time.After(attemptTimeout):
		}
	}
	jq.Stop()
}

// Stop cancels the held jobs without delivering their results.
func (jq *JobQueue) Stop() {
	jq.StopAccepting()
	jq.cancelJobs()
	jq.cancelReports()
	jq.wg.Wait()
	jq.logger.Info("Job queue stopped")
}

// Enqueue adds a job to the priority queue and cancels its earlier attempts. The
// worker can still hold one if its push timed out at the master but arrived. For
// the same reason pushes can arrive out of order, so an older attempt is refused.
func (jq *JobQueue) Enqueue(ctx context.Context, j *job.Job) error {
	jq.mu.Lock()
	defer jq.mu.Unlock()

	if jq.stopping {
		return errors.New("worker is stopping")
	}
	for id := range jq.held {
		if id.JobID != j.ID {
			continue
		}
		if id.Attempt >= j.Attempt {
			return fmt.Errorf("already holds attempt %d of job %s, not taking attempt %d", id.Attempt, j.ID, j.Attempt)
		}
		jq.cancelLocked(id)
	}

	heap.Push(&jq.queue, &queuedJob{job: j, ctx: ctx})
	jq.held[j.AttemptID()] = struct{}{}

	jq.logger.Debug("Job enqueued",
		zap.String("job_id", j.ID),
		zap.Int("priority", j.Priority),
		zap.Int("queue_size", len(jq.queue)))

	jq.wake.Signal()
	return nil
}

func (jq *JobQueue) worker(id int) {
	defer jq.wg.Done()

	jq.logger.Debug("Job queue worker started", zap.Int("worker_id", id))

	for {
		jq.mu.Lock()

		for len(jq.queue) == 0 {
			if jq.stopping {
				jq.mu.Unlock()
				jq.logger.Debug("Job queue worker stopped", zap.Int("worker_id", id))
				return
			}
			jq.wake.Wait()
		}

		// Unqueue and start under one lock, so Cancel always finds a job
		// either queued or running.
		item := heap.Pop(&jq.queue).(*queuedJob)
		jobCtx, cancel := context.WithCancel(item.ctx)
		current := &execution{cancel: cancel, stopped: make(chan struct{})}
		var earlier []*execution // attempts of this job that Enqueue cancelled
		err := item.job.Start(time.Now())
		if err == nil {
			for id, e := range jq.running {
				if id.JobID == item.job.ID {
					earlier = append(earlier, e)
				}
			}
			jq.running[item.job.AttemptID()] = current
		}
		jq.mu.Unlock()

		jq.logger.Info("Processing job from queue",
			zap.String("job_id", item.job.ID),
			zap.Int("priority", item.job.Priority),
			zap.Int("worker_id", id))

		if err != nil {
			cancel()
			jq.logger.Error("Failed to start job",
				zap.String("job_id", item.job.ID),
				zap.Error(err))
			if jq.reporter != nil {
				failResult := &job.Result{
					Success: false,
					Error:   fmt.Sprintf("failed to start job: %v", err),
				}
				if reportErr := jq.reporter.ReportResult(jq.reportsCtx, item.job.AttemptID(), failResult); reportErr != nil {
					jq.logger.Error("Failed to report job start failure", zap.Error(reportErr))
				}
			}
			jq.release(item.job.AttemptID())
			continue
		}

		for _, e := range earlier {
			<-e.stopped
		}
		detach := context.AfterFunc(jq.jobsCtx, cancel)
		result := jq.executor.Execute(jobCtx, item.job)
		detach()
		cancel()
		close(current.stopped)

		if jq.reporter != nil {
			if err := jq.reporter.ReportResult(jq.reportsCtx, item.job.AttemptID(), result); err != nil {
				jq.logger.Error("Failed to report job result",
					zap.String("job_id", item.job.ID),
					zap.Error(err))
			}
		}
		jq.release(item.job.AttemptID())
	}
}

// Cancel drops a queued attempt, so it never runs and reports no result, or
// stops a running one. It returns false if this worker does not hold it.
func (jq *JobQueue) Cancel(id job.AttemptID) bool {
	jq.mu.Lock()
	defer jq.mu.Unlock()
	return jq.cancelLocked(id)
}

func (jq *JobQueue) cancelLocked(id job.AttemptID) bool {
	if e, ok := jq.running[id]; ok {
		e.cancel()
		return true
	}
	i := slices.IndexFunc(jq.queue, func(item *queuedJob) bool { return item.job.AttemptID() == id })
	if i < 0 {
		return false
	}
	heap.Remove(&jq.queue, i)
	delete(jq.held, id)
	return true
}

// release forgets an attempt once its result has been delivered (or given up on).
func (jq *JobQueue) release(id job.AttemptID) {
	jq.mu.Lock()
	defer jq.mu.Unlock()
	delete(jq.held, id)
	delete(jq.running, id)
}

func (jq *JobQueue) Running() []*proto.JobAttempt {
	jq.mu.Lock()
	defer jq.mu.Unlock()
	return attemptsToProto(jq.running)
}

// Held returns every attempt this worker holds: queued, running, or with its
// result not yet delivered.
func (jq *JobQueue) Held() []*proto.JobAttempt {
	jq.mu.Lock()
	defer jq.mu.Unlock()
	return attemptsToProto(jq.held)
}

// load is the number of slots the leader must count as taken. A stopping worker
// has none to give.
func (jq *JobQueue) load() int {
	jq.mu.Lock()
	defer jq.mu.Unlock()
	if jq.stopping {
		return jq.workers
	}
	return len(jq.held)
}

func attemptsToProto[V any](attempts map[job.AttemptID]V) []*proto.JobAttempt {
	list := make([]*proto.JobAttempt, 0, len(attempts))
	for id := range attempts {
		list = append(list, &proto.JobAttempt{JobId: id.JobID, Attempt: id.Attempt})
	}
	return list
}
