package worker

import (
	"context"
	"time"

	proto "github.com/francisco3ferraz/conductor/api/proto"
	"go.uber.org/zap"
)

// HeartbeatSender manages periodic heartbeat transmission to master
type HeartbeatSender struct {
	workerID    string
	heartbeat   func(ctx context.Context, req *proto.HeartbeatRequest) error
	interval    time.Duration
	getStats    func() (active, completed, failed int32)
	heldJobs    func() []string
	runningJobs func() []string
	logger      *zap.Logger
	stopCh      chan struct{}
}

// NewHeartbeatSender creates a new heartbeat sender. heartbeat delivers one
// heartbeat to the leader; heldJobs lists the jobs the worker holds and
// runningJobs the held jobs that have started.
func NewHeartbeatSender(
	workerID string,
	heartbeat func(ctx context.Context, req *proto.HeartbeatRequest) error,
	interval time.Duration,
	getStats func() (active, completed, failed int32),
	heldJobs func() []string,
	runningJobs func() []string,
	logger *zap.Logger,
) *HeartbeatSender {
	return &HeartbeatSender{
		workerID:    workerID,
		heartbeat:   heartbeat,
		interval:    interval,
		getStats:    getStats,
		heldJobs:    heldJobs,
		runningJobs: runningJobs,
		logger:      logger,
		stopCh:      make(chan struct{}),
	}
}

// Start begins sending periodic heartbeats
func (h *HeartbeatSender) Start(ctx context.Context) {
	ticker := time.NewTicker(h.interval)
	defer ticker.Stop()

	h.logger.Info("Heartbeat sender started",
		zap.String("worker_id", h.workerID),
		zap.Duration("interval", h.interval),
	)

	for {
		select {
		case <-ctx.Done():
			h.logger.Info("Heartbeat sender stopped (context cancelled)")
			return
		case <-h.stopCh:
			h.logger.Info("Heartbeat sender stopped")
			return
		case <-ticker.C:
			if err := h.send(ctx); err != nil {
				h.logger.Error("Failed to send heartbeat", zap.Error(err))
			}
		}
	}
}

// Stop stops the heartbeat sender
func (h *HeartbeatSender) Stop() {
	close(h.stopCh)
}

// send sends a single heartbeat to the master
func (h *HeartbeatSender) send(ctx context.Context) error {
	active, completed, failed := h.getStats()

	err := h.heartbeat(ctx, &proto.HeartbeatRequest{
		WorkerId: h.workerID,
		Stats: &proto.WorkerStats{
			ActiveJobs:    active,
			CompletedJobs: completed,
			FailedJobs:    failed,
		},
		HeldJobIds:    h.heldJobs(),
		RunningJobIds: h.runningJobs(),
	})
	if err != nil {
		return err
	}

	h.logger.Debug("Heartbeat sent",
		zap.String("worker_id", h.workerID),
		zap.Int32("active_jobs", active),
	)

	return nil
}
