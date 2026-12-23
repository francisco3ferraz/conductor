package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/config"
	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
	"google.golang.org/grpc/credentials/insecure"
)

// Helper function to create test config
func testConfig() *config.Config {
	return &config.Config{
		Scheduler: config.SchedulerConfig{
			AssignmentTimeout: 5 * time.Second,
		},
		Worker: config.WorkerConfig{
			HeartbeatTimeout: 10 * time.Second,
		},
		Raft: config.RaftConfig{
			BarrierTimeout: 5 * time.Second,
		},
	}
}

func TestScheduler_NewScheduler(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	m := metrics.NewMetricsWithRegistry(prometheus.NewRegistry(), "test")
	fsm := consensus.NewFSM(m, logger)
	cfg := testConfig()

	scheduler := NewScheduler(nil, fsm, cfg, insecure.NewCredentials(), m, logger)

	assert.NotNil(t, scheduler)
	assert.NotNil(t, scheduler.stopCh)
	assert.NotNil(t, scheduler.logger)
	assert.Equal(t, fsm, scheduler.fsm)
}

func TestScheduler_SchedulePendingJobs_NoWorkers(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	m := metrics.NewMetricsWithRegistry(prometheus.NewRegistry(), "test")
	fsm := consensus.NewFSM(m, logger)
	cfg := testConfig()
	scheduler := NewScheduler(nil, fsm, cfg, insecure.NewCredentials(), m, logger)

	// Schedule without workers - should not crash
	ctx := context.Background()
	scheduler.schedulePendingJobs(ctx)

	// No jobs to schedule, just verifying it doesn't crash
}

func TestScheduler_Stop(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	m := metrics.NewMetricsWithRegistry(prometheus.NewRegistry(), "test")
	fsm := consensus.NewFSM(m, logger)
	cfg := testConfig()
	scheduler := NewScheduler(nil, fsm, cfg, insecure.NewCredentials(), m, logger)

	// Stop should not panic
	scheduler.Stop()
}
