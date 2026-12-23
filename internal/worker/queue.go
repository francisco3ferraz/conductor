package worker

import (
	"container/heap"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	proto "github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/job"
	"go.uber.org/zap"
)

// ResultReporter defines the interface for reporting job results
type ResultReporter interface {
	ReportResult(ctx context.Context, id job.AttemptID, result *job.Result) error
}

// JobQueueItem wraps a job with its context for priority queue
type JobQueueItem struct {
	Job     *job.Job
	Context context.Context
	Index   int // heap index
}

// PriorityJobQueue implements a priority queue for jobs
type PriorityJobQueue []*JobQueueItem

func (pq PriorityJobQueue) Len() int { return len(pq) }

func (pq PriorityJobQueue) Less(i, j int) bool {
	// Higher priority comes first
	if pq[i].Job.Priority != pq[j].Job.Priority {
		return pq[i].Job.Priority > pq[j].Job.Priority
	}
	// If same priority, FIFO (older jobs first)
	return pq[i].Job.CreatedAt.Before(pq[j].Job.CreatedAt)
}

func (pq PriorityJobQueue) Swap(i, j int) {
	pq[i], pq[j] = pq[j], pq[i]
	pq[i].Index = i
	pq[j].Index = j
}

func (pq *PriorityJobQueue) Push(x interface{}) {
	n := len(*pq)
	item := x.(*JobQueueItem)
	item.Index = n
	*pq = append(*pq, item)
}

func (pq *PriorityJobQueue) Pop() interface{} {
	old := *pq
	n := len(old)
	item := old[n-1]
	old[n-1] = nil  // avoid memory leak
	item.Index = -1 // for safety
	*pq = old[0 : n-1]
	return item
}

// execution is an attempt that has started.
type execution struct {
	cancel  context.CancelFunc
	stopped chan struct{} // closed once the executor has returned
}

// JobQueue manages a priority queue of jobs for worker execution
type JobQueue struct {
	queue    PriorityJobQueue
	held     map[job.AttemptID]struct{}   // from enqueue until the result is delivered
	running  map[job.AttemptID]*execution // the held attempts that have started executing
	mu       sync.Mutex
	notEmpty *sync.Cond
	executor *Executor
	reporter ResultReporter
	logger   *zap.Logger
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	workers  int // number of concurrent workers
}

// NewJobQueue creates a new priority job queue
func NewJobQueue(executor *Executor, reporter ResultReporter, concurrency int, logger *zap.Logger) *JobQueue {
	ctx, cancel := context.WithCancel(context.Background())
	jq := &JobQueue{
		queue:    make(PriorityJobQueue, 0),
		held:     make(map[job.AttemptID]struct{}),
		running:  make(map[job.AttemptID]*execution),
		executor: executor,
		reporter: reporter,
		logger:   logger,
		ctx:      ctx,
		cancel:   cancel,
		workers:  concurrency,
	}
	jq.notEmpty = sync.NewCond(&jq.mu)
	heap.Init(&jq.queue)
	return jq
}

// Start begins processing jobs from the queue
func (jq *JobQueue) Start() {
	jq.logger.Info("Starting job queue workers", zap.Int("concurrency", jq.workers))
	for i := 0; i < jq.workers; i++ {
		jq.wg.Add(1)
		go jq.worker(i)
	}
}

// Stop stops the job queue
func (jq *JobQueue) Stop() {
	jq.cancel()
	jq.notEmpty.Broadcast() // wake up all workers
	jq.wg.Wait()
	jq.logger.Info("Job queue stopped")
}

// Enqueue adds a job to the priority queue and cancels its earlier attempts. The
// worker can still hold one if its push timed out at the master but arrived. For
// the same reason pushes can arrive out of order, so an older attempt is refused.
func (jq *JobQueue) Enqueue(ctx context.Context, j *job.Job) error {
	jq.mu.Lock()
	defer jq.mu.Unlock()

	for id := range jq.held {
		if id.JobID != j.ID {
			continue
		}
		if id.Attempt >= j.Attempt {
			return fmt.Errorf("already holds attempt %d of job %s, not taking attempt %d", id.Attempt, j.ID, j.Attempt)
		}
		jq.cancelLocked(id)
	}

	item := &JobQueueItem{
		Job:     j,
		Context: ctx,
	}
	heap.Push(&jq.queue, item)
	jq.held[j.AttemptID()] = struct{}{}

	jq.logger.Debug("Job enqueued",
		zap.String("job_id", j.ID),
		zap.Int("priority", j.Priority),
		zap.Int("queue_size", len(jq.queue)))

	jq.notEmpty.Signal() // wake up one worker
	return nil
}

// worker processes jobs from the queue
func (jq *JobQueue) worker(id int) {
	defer jq.wg.Done()

	jq.logger.Debug("Job queue worker started", zap.Int("worker_id", id))

	for {
		jq.mu.Lock()

		// Wait for a job or shutdown
		for len(jq.queue) == 0 {
			select {
			case <-jq.ctx.Done():
				jq.mu.Unlock()
				jq.logger.Debug("Job queue worker stopped", zap.Int("worker_id", id))
				return
			default:
				jq.notEmpty.Wait()
				// Check again if we should shutdown
				if jq.ctx.Err() != nil {
					jq.mu.Unlock()
					return
				}
			}
		}

		// Unqueue and start under one lock, so Cancel always finds a job
		// either queued or running.
		item := heap.Pop(&jq.queue).(*JobQueueItem)
		jobCtx, cancel := context.WithCancel(item.Context)
		current := &execution{cancel: cancel, stopped: make(chan struct{})}
		var earlier []*execution // attempts of this job that Enqueue cancelled
		err := item.Job.Start(time.Now())
		if err == nil {
			for id, e := range jq.running {
				if id.JobID == item.Job.ID {
					earlier = append(earlier, e)
				}
			}
			jq.running[item.Job.AttemptID()] = current
		}
		jq.mu.Unlock()

		jq.logger.Info("Processing job from queue",
			zap.String("job_id", item.Job.ID),
			zap.Int("priority", item.Job.Priority),
			zap.Int("worker_id", id))

		if err != nil {
			cancel()
			jq.logger.Error("Failed to start job",
				zap.String("job_id", item.Job.ID),
				zap.Error(err))
			// Report failure since job is in invalid state
			if jq.reporter != nil {
				failResult := &job.Result{
					Success: false,
					Error:   fmt.Sprintf("failed to start job: %v", err),
				}
				if reportErr := jq.reporter.ReportResult(jq.ctx, item.Job.AttemptID(), failResult); reportErr != nil {
					jq.logger.Error("Failed to report job start failure", zap.Error(reportErr))
				}
			}
			jq.release(item.Job.AttemptID())
			continue
		}

		for _, e := range earlier {
			<-e.stopped
		}
		result := jq.executor.Execute(jobCtx, item.Job)
		cancel()
		close(current.stopped)

		// Report result
		if jq.reporter != nil {
			if err := jq.reporter.ReportResult(jq.ctx, item.Job.AttemptID(), result); err != nil {
				jq.logger.Error("Failed to report job result",
					zap.String("job_id", item.Job.ID),
					zap.Error(err))
			}
		}
		jq.release(item.Job.AttemptID())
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
	i := slices.IndexFunc(jq.queue, func(item *JobQueueItem) bool { return item.Job.AttemptID() == id })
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

// Running returns the held attempts that have started executing.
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

func attemptsToProto[V any](attempts map[job.AttemptID]V) []*proto.JobAttempt {
	list := make([]*proto.JobAttempt, 0, len(attempts))
	for id := range attempts {
		list = append(list, &proto.JobAttempt{JobId: id.JobID, Attempt: id.Attempt})
	}
	return list
}

// Size returns the current queue size
func (jq *JobQueue) Size() int {
	jq.mu.Lock()
	defer jq.mu.Unlock()
	return len(jq.queue)
}
