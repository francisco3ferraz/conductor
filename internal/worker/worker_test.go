package worker

import (
	"context"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
)

// ========== Executor Tests ==========

func TestExecutor_NewExecutor(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	executor := NewExecutor("worker-1", logger)

	assert.NotNil(t, executor)
	assert.Equal(t, "worker-1", executor.workerID)
}

func TestExecutor_Execute_ImageProcessing(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	executor := NewExecutor("worker-1", logger)

	j := job.New(job.TypeImageProcessing, []byte("test-image.jpg"), 5, 3, 0, "test-node")
	ctx := context.Background()

	result := executor.Execute(ctx, j)

	assert.NotNil(t, result)
	assert.True(t, result.Success)
	assert.Greater(t, result.DurationMs, int64(0))
	assert.NotEmpty(t, result.Output)
}

func TestExecutor_Execute_WebScraping(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	executor := NewExecutor("worker-1", logger)

	j := job.New(job.TypeWebScraping, []byte("https://example.com"), 5, 3, 0, "test-node")
	ctx := context.Background()

	result := executor.Execute(ctx, j)

	// Web scraping has random success (90% success rate in executor)
	// Just verify we get a result with duration
	assert.NotNil(t, result)
	assert.Greater(t, result.DurationMs, int64(0))
}

func TestExecutor_Execute_DataAnalysis(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	executor := NewExecutor("worker-1", logger)

	j := job.New(job.TypeDataAnalysis, []byte("data.csv"), 5, 3, 0, "test-node")
	ctx := context.Background()

	result := executor.Execute(ctx, j)

	assert.NotNil(t, result)
	assert.True(t, result.Success)
	assert.Greater(t, result.DurationMs, int64(0))
}

func TestExecutor_CancelledSleepStopsEarly(t *testing.T) {
	executor := NewExecutor("worker-1", zap.NewNop())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan *job.Result, 1)
	go func() {
		done <- executor.Execute(ctx, job.New(job.TypeTestSleep, nil, 5, 3, 0, "test-node"))
	}()

	cancel()

	select {
	case result := <-done:
		assert.False(t, result.Success)
		assert.Equal(t, "context canceled", result.Error)
	case <-time.After(5 * time.Second):
		t.Fatal("test_sleep kept sleeping after it was cancelled")
	}
}
