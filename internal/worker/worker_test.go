package worker

import (
	"context"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// execute runs a job on the bubble's fake clock and returns how long it took.
func execute(ctx context.Context, exec *Executor, jobType job.Type) (*job.Result, time.Duration) {
	start := time.Now()
	result := exec.Execute(ctx, job.New(jobType, []byte("input"), 5, 3, 0, "test-node"))
	return result, time.Since(start)
}

func TestExecutor_RunsEachType(t *testing.T) {
	for _, tc := range []struct {
		jobType  job.Type
		min, max time.Duration
		output   string
	}{
		{job.TypeImageProcessing, time.Second, 3 * time.Second, "Processed image: input (worker: worker-1)"},
		{job.TypeDataAnalysis, 3 * time.Second, 5 * time.Second, "Analyzed data: input (worker: worker-1)"},
		{job.TypeTestSleep, 30 * time.Second, 30 * time.Second, ""},
	} {
		t.Run(tc.jobType.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				result, took := execute(t.Context(), NewExecutor("worker-1", zap.NewNop()), tc.jobType)

				assert.True(t, result.Success)
				assert.Empty(t, result.Error)
				assert.Equal(t, tc.output, string(result.Output))
				assert.GreaterOrEqual(t, took, tc.min)
				assert.LessOrEqual(t, took, tc.max)
				assert.Equal(t, took.Milliseconds(), result.DurationMs)
			})
		})
	}
}

func TestExecutor_WebScrapingSucceedsOrTimesOut(t *testing.T) {
	// The two draws are neighbouring float32s, so any other success rate fails a case.
	for _, tc := range []struct {
		name    string
		draw    float32
		success bool
		output  string
		err     string
	}{
		{"succeeds just below 0.9", math.Nextafter32(0.9, 0), true, "Scraped data from: input (worker: worker-1)", ""},
		{"times out from 0.9", 0.9, false, "", "scraping failed: timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				exec := NewExecutor("worker-1", zap.NewNop())
				require.NotNil(t, exec.randFloat32, "NewExecutor sets the real source")
				exec.randFloat32 = func() float32 { return tc.draw }

				result, took := execute(t.Context(), exec, job.TypeWebScraping)

				assert.Equal(t, tc.success, result.Success)
				assert.Equal(t, tc.output, string(result.Output))
				assert.Equal(t, tc.err, result.Error)
				assert.GreaterOrEqual(t, took, 2*time.Second)
				assert.Less(t, took, 4*time.Second)
				assert.Equal(t, took.Milliseconds(), result.DurationMs)
			})
		})
	}
}

func TestExecutor_CancelStopsEveryTypeAtOnce(t *testing.T) {
	for _, jobType := range []job.Type{job.TypeImageProcessing, job.TypeWebScraping, job.TypeDataAnalysis, job.TypeTestSleep} {
		t.Run(jobType.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				time.AfterFunc(500*time.Millisecond, cancel)

				result, took := execute(ctx, NewExecutor("worker-1", zap.NewNop()), jobType)

				assert.False(t, result.Success)
				assert.Equal(t, "context canceled", result.Error)
				assert.Equal(t, 500*time.Millisecond, took)
			})
		})
	}
}
