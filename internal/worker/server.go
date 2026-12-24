package worker

import (
	"context"
	"fmt"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/job"
	"go.uber.org/zap"
)

type Server struct {
	proto.UnimplementedWorkerServiceServer
	jobQueue *JobQueue
	logger   *zap.Logger
}

func NewServer(jobQueue *JobQueue, logger *zap.Logger) *Server {
	return &Server{
		jobQueue: jobQueue,
		logger:   logger,
	}
}

func (w *Server) AssignJob(ctx context.Context, req *proto.AssignJobRequest) (*proto.AssignJobResponse, error) {
	w.logger.Info("Received job assignment",
		zap.String("job_id", req.Job.Id),
		zap.Int64("attempt", req.Job.Attempt),
		zap.Int32("priority", req.Job.Priority),
	)

	j := &job.Job{
		ID:        req.Job.Id,
		URL:       req.Job.Url,
		Body:      req.Job.Body,
		Priority:  int(req.Job.Priority),
		CreatedAt: req.Job.CreatedAt.AsTime(),
		Attempt:   req.Job.Attempt,
	}
	if err := w.jobQueue.Enqueue(j); err != nil {
		return &proto.AssignJobResponse{Accepted: false, Message: err.Error()}, nil
	}

	return &proto.AssignJobResponse{
		Accepted: true,
		Message:  "Job accepted and queued for execution",
	}, nil
}

func (w *Server) CancelJob(ctx context.Context, req *proto.WorkerCancelJobRequest) (*proto.WorkerCancelJobResponse, error) {
	w.logger.Info("Received job cancellation request",
		zap.String("job_id", req.JobId),
		zap.Int64("attempt", req.Attempt),
		zap.String("reason", req.Reason),
	)

	if w.jobQueue.Cancel(job.AttemptID{JobID: req.JobId, Attempt: req.Attempt}) {
		return &proto.WorkerCancelJobResponse{
			Cancelled: true,
			Message:   fmt.Sprintf("Job %s cancelled: %s", req.JobId, req.Reason),
		}, nil
	}

	return &proto.WorkerCancelJobResponse{
		Cancelled: false,
		Message:   fmt.Sprintf("Job %s not found or already completed", req.JobId),
	}, nil
}
