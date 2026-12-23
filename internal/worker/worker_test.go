package worker

import (
	"context"
	"testing"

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
