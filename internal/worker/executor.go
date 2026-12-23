package worker

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
	"go.uber.org/zap"
)

// Executor simulates jobs: it sleeps instead of doing real work.
type Executor struct {
	workerID string
	logger   *zap.Logger
	// Jobs run concurrently, so this must be safe for concurrent use; a *rand.Rand's method is not.
	randFloat32 func() float32
}

func NewExecutor(workerID string, logger *zap.Logger) *Executor {
	return &Executor{
		workerID:    workerID,
		logger:      logger,
		randFloat32: rand.Float32,
	}
}

// Execute fails the job if ctx is cancelled.
func (e *Executor) Execute(ctx context.Context, j *job.Job) *job.Result {
	e.logger.Info("Executing job",
		zap.String("job_id", j.ID),
		zap.Int64("attempt", j.Attempt),
		zap.String("type", j.Type.String()),
		zap.String("worker_id", e.workerID),
	)

	startTime := time.Now()

	var result *job.Result
	switch j.Type {
	case job.TypeImageProcessing:
		result = e.executeImageProcessing(ctx, j)
	case job.TypeWebScraping:
		result = e.executeWebScraping(ctx, j)
	case job.TypeDataAnalysis:
		result = e.executeDataAnalysis(ctx, j)
	case job.TypeTestSleep:
		select {
		case <-time.After(30 * time.Second):
			result = &job.Result{Success: true}
		case <-ctx.Done():
			result = job.NewErrorResult(ctx.Err(), 0)
		}
	default:
		result = job.NewErrorResult(fmt.Errorf("unknown job type: %s", j.Type), 0)
	}

	duration := time.Since(startTime)
	result.DurationMs = duration.Milliseconds()

	e.logger.Info("Job execution complete",
		zap.String("job_id", j.ID),
		zap.Int64("attempt", j.Attempt),
		zap.Bool("success", result.Success),
		zap.Duration("duration", duration),
	)

	return result
}

func (e *Executor) executeImageProcessing(ctx context.Context, j *job.Job) *job.Result {
	processingTime := time.Duration(1000+rand.Intn(2000)) * time.Millisecond

	select {
	case <-time.After(processingTime):
		output := fmt.Sprintf("Processed image: %s (worker: %s)", string(j.Payload), e.workerID)
		return job.NewResult([]byte(output), processingTime)
	case <-ctx.Done():
		return job.NewErrorResult(ctx.Err(), processingTime)
	}
}

func (e *Executor) executeWebScraping(ctx context.Context, j *job.Job) *job.Result {
	processingTime := time.Duration(2000+rand.Intn(2000)) * time.Millisecond

	select {
	case <-time.After(processingTime):
		if e.randFloat32() < 0.9 {
			output := fmt.Sprintf("Scraped data from: %s (worker: %s)", string(j.Payload), e.workerID)
			return job.NewResult([]byte(output), processingTime)
		}
		return job.NewErrorResult(fmt.Errorf("scraping failed: timeout"), processingTime)
	case <-ctx.Done():
		return job.NewErrorResult(ctx.Err(), processingTime)
	}
}

func (e *Executor) executeDataAnalysis(ctx context.Context, j *job.Job) *job.Result {
	processingTime := time.Duration(3000+rand.Intn(2000)) * time.Millisecond

	select {
	case <-time.After(processingTime):
		output := fmt.Sprintf("Analyzed data: %s (worker: %s)", string(j.Payload), e.workerID)
		return job.NewResult([]byte(output), processingTime)
	case <-ctx.Done():
		return job.NewErrorResult(ctx.Err(), processingTime)
	}
}
