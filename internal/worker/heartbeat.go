package worker

import (
	"context"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"go.uber.org/zap"
)

type heartbeatSender struct {
	workerID  string
	heartbeat func(ctx context.Context, req *proto.HeartbeatRequest) error
	interval  time.Duration
	held      func() []*proto.JobAttempt
	running   func() []*proto.JobAttempt
	load      func() int
	logger    *zap.Logger
}

func newHeartbeatSender(
	workerID string,
	heartbeat func(ctx context.Context, req *proto.HeartbeatRequest) error,
	interval time.Duration,
	held func() []*proto.JobAttempt,
	running func() []*proto.JobAttempt,
	load func() int,
	logger *zap.Logger,
) *heartbeatSender {
	return &heartbeatSender{
		workerID:  workerID,
		heartbeat: heartbeat,
		interval:  interval,
		held:      held,
		running:   running,
		load:      load,
		logger:    logger,
	}
}

// start sends a heartbeat every interval, the first after one interval, and
// blocks until ctx ends.
func (h *heartbeatSender) start(ctx context.Context) {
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
		case <-ticker.C:
			if err := h.send(ctx); err != nil {
				h.logger.Error("Failed to send heartbeat", zap.Error(err))
			}
		}
	}
}

func (h *heartbeatSender) send(ctx context.Context) error {
	active := int32(h.load())

	err := h.heartbeat(ctx, &proto.HeartbeatRequest{
		WorkerId: h.workerID,
		Stats:    &proto.WorkerStats{ActiveJobs: active},
		Held:     h.held(),
		Running:  h.running(),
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
