package worker

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// execute runs a job on the bubble's fake clock and returns how long it took.
func execute(ctx context.Context, jobType job.Type) (*job.Result, time.Duration) {
	start := time.Now()
	result := NewExecutor("worker-1", zap.NewNop()).Execute(ctx, job.New(jobType, []byte("input"), 5, 3, 0, "test-node"))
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
				result, took := execute(t.Context(), tc.jobType)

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

// Scraping fails one time in ten, so in 300 runs both outcomes are certain
// enough: missing one has a chance of 0.9^300, about 2 in 10^14.
func TestExecutor_WebScrapingSucceedsOrTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var succeeded, failed int
		for range 300 {
			result, took := execute(t.Context(), job.TypeWebScraping)

			require.GreaterOrEqual(t, took, 2*time.Second)
			require.Less(t, took, 4*time.Second)
			require.Equal(t, took.Milliseconds(), result.DurationMs)
			if result.Success {
				succeeded++
				require.Equal(t, "Scraped data from: input (worker: worker-1)", string(result.Output))
			} else {
				failed++
				require.Equal(t, "scraping failed: timeout", result.Error)
			}
		}
		assert.NotZero(t, succeeded)
		assert.NotZero(t, failed)
	})
}

func TestExecutor_CancelStopsEveryTypeAtOnce(t *testing.T) {
	for _, jobType := range []job.Type{job.TypeImageProcessing, job.TypeWebScraping, job.TypeDataAnalysis, job.TypeTestSleep} {
		t.Run(jobType.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				time.AfterFunc(500*time.Millisecond, cancel)

				result, took := execute(ctx, jobType)

				assert.False(t, result.Success)
				assert.Equal(t, "context canceled", result.Error)
				assert.Equal(t, 500*time.Millisecond, took)
			})
		})
	}
}
