package rpc

import (
	"context"
	"fmt"

	proto "github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/worker"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// WorkerServer implements the gRPC WorkerService
type WorkerServer struct {
	proto.UnimplementedWorkerServiceServer
	executor *worker.Executor
	jobQueue *worker.JobQueue
	logger   *zap.Logger
}

func NewWorkerServer(exec *worker.Executor, jobQueue *worker.JobQueue, logger *zap.Logger) *WorkerServer {
	return &WorkerServer{
		executor: exec,
		jobQueue: jobQueue,
		logger:   logger,
	}
}

// AssignJob receives a job assignment from the master
func (w *WorkerServer) AssignJob(ctx context.Context, req *proto.AssignJobRequest) (*proto.AssignJobResponse, error) {
	w.logger.Info("Received job assignment",
		zap.String("job_id", req.Job.Id),
		zap.String("type", req.Job.Type),
		zap.Int32("priority", req.Job.Priority),
	)

	j, err := protoToJob(req.Job)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	// Not ctx: it ends when this call returns, and the job runs longer.
	w.jobQueue.Enqueue(context.Background(), j)

	return &proto.AssignJobResponse{
		Accepted: true,
		Message:  "Job accepted and queued for execution",
	}, nil
}

// CancelJob cancels a running job on this worker
func (w *WorkerServer) CancelJob(ctx context.Context, req *proto.WorkerCancelJobRequest) (*proto.WorkerCancelJobResponse, error) {
	w.logger.Info("Received job cancellation request",
		zap.String("job_id", req.JobId),
		zap.String("reason", req.Reason),
	)

	cancelled := w.executor.Cancel(req.JobId)

	if cancelled {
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

func protoToJob(pj *proto.Job) (*job.Job, error) {
	jobType, err := job.ParseType(pj.Type)
	if err != nil {
		return nil, err
	}
	jobStatus, err := job.ParseStatus(pj.Status)
	if err != nil {
		return nil, err
	}

	j := &job.Job{
		ID:             pj.Id,
		Type:           jobType,
		Payload:        pj.Payload,
		Priority:       int(pj.Priority),
		Status:         jobStatus,
		AssignedTo:     pj.AssignedTo,
		RetryCount:     int(pj.RetryCount),
		MaxRetries:     int(pj.MaxRetries),
		ErrorMessage:   pj.ErrorMessage,
		TimeoutSeconds: pj.TimeoutSeconds,
	}

	if pj.CreatedAt != nil {
		j.CreatedAt = pj.CreatedAt.AsTime()
	}
	if pj.StartedAt != nil {
		j.StartedAt = pj.StartedAt.AsTime()
	}
	if pj.CompletedAt != nil {
		j.CompletedAt = pj.CompletedAt.AsTime()
	}

	return j, nil
}
