package worker

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
	"go.uber.org/zap"
)

// Executor executes jobs
type Executor struct {
	workerID  string
	logger    *zap.Logger
	executing map[string]context.CancelFunc // job ID -> cancel func
	mu        sync.RWMutex                  // protects executing map
}

// NewExecutor creates a new job executor
func NewExecutor(workerID string, logger *zap.Logger) *Executor {
	return &Executor{
		workerID:  workerID,
		logger:    logger,
		executing: make(map[string]context.CancelFunc),
	}
}

// Execute runs a job and returns the result
func (e *Executor) Execute(ctx context.Context, j *job.Job) *job.Result {
	// Create cancellable context for this job
	jobCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Register cancel function so job can be cancelled externally
	e.mu.Lock()
	e.executing[j.ID] = cancel
	e.mu.Unlock()

	// Ensure cleanup on exit
	defer func() {
		e.mu.Lock()
		delete(e.executing, j.ID)
		e.mu.Unlock()
	}()

	e.logger.Info("Executing job",
		zap.String("job_id", j.ID),
		zap.String("type", j.Type.String()),
		zap.String("worker_id", e.workerID),
	)

	startTime := time.Now()

	// Simulate job execution based on type
	var result *job.Result
	switch j.Type {
	case job.TypeImageProcessing:
		result = e.executeImageProcessing(jobCtx, j)
	case job.TypeWebScraping:
		result = e.executeWebScraping(jobCtx, j)
	case job.TypeDataAnalysis:
		result = e.executeDataAnalysis(jobCtx, j)
	case job.TypeTestSleep:
		time.Sleep(30 * time.Second)
		result = &job.Result{Success: true}
	default:
		result = job.NewErrorResult(fmt.Errorf("unknown job type: %s", j.Type), 0)
	}

	duration := time.Since(startTime)
	result.DurationMs = duration.Milliseconds()

	e.logger.Info("Job execution complete",
		zap.String("job_id", j.ID),
		zap.Bool("success", result.Success),
		zap.Duration("duration", duration),
	)

	return result
}

// executeImageProcessing simulates image processing
func (e *Executor) executeImageProcessing(ctx context.Context, j *job.Job) *job.Result {
	// Simulate processing time: 1-3 seconds
	processingTime := time.Duration(1000+rand.Intn(2000)) * time.Millisecond

	select {
	case <-time.After(processingTime):
		// Success
		output := fmt.Sprintf("Processed image: %s (worker: %s)", string(j.Payload), e.workerID)
		return job.NewResult([]byte(output), processingTime)
	case <-ctx.Done():
		// Cancelled
		return job.NewErrorResult(ctx.Err(), processingTime)
	}
}

// executeWebScraping simulates web scraping
func (e *Executor) executeWebScraping(ctx context.Context, j *job.Job) *job.Result {
	// Simulate scraping time: 2-4 seconds
	processingTime := time.Duration(2000+rand.Intn(2000)) * time.Millisecond

	select {
	case <-time.After(processingTime):
		// Random success/failure (90% success rate)
		if rand.Float32() < 0.9 {
			output := fmt.Sprintf("Scraped data from: %s (worker: %s)", string(j.Payload), e.workerID)
			return job.NewResult([]byte(output), processingTime)
		} else {
			return job.NewErrorResult(fmt.Errorf("scraping failed: timeout"), processingTime)
		}
	case <-ctx.Done():
		return job.NewErrorResult(ctx.Err(), processingTime)
	}
}

// executeDataAnalysis simulates data analysis
func (e *Executor) executeDataAnalysis(ctx context.Context, j *job.Job) *job.Result {
	// Simulate analysis time: 3-5 seconds
	processingTime := time.Duration(3000+rand.Intn(2000)) * time.Millisecond

	select {
	case <-time.After(processingTime):
		output := fmt.Sprintf("Analyzed data: %s (worker: %s)", string(j.Payload), e.workerID)
		return job.NewResult([]byte(output), processingTime)
	case <-ctx.Done():
		return job.NewErrorResult(ctx.Err(), processingTime)
	}
}

// Cancel cancels a running job
func (e *Executor) Cancel(jobID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	if cancel, ok := e.executing[jobID]; ok {
		cancel()
		delete(e.executing, jobID)
		e.logger.Info("Cancelled job", zap.String("job_id", jobID))
		return true
	}
	return false
}

// IsExecuting returns true if the job is currently executing
func (e *Executor) IsExecuting(jobID string) bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	_, ok := e.executing[jobID]
	return ok
}
